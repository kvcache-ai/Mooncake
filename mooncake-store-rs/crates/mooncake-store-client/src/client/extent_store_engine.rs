use super::*;

#[path = "extent_store_manifest_log.rs"]
mod extent_store_manifest_log;
use extent_store_manifest_log::{ExtentStoreManifestLog, ManifestScanIntegrity};

#[cfg(feature = "gds")]
use std::ffi::CString;
use std::fs::{File as ExtentStoreFile, OpenOptions};
use std::io::{self, Read, Write};
use std::ops::DerefMut;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path as ExtentStorePath, PathBuf as ExtentStorePathBuf};
use std::ptr::NonNull;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::mpsc::{channel as extent_store_channel, Sender};
use std::thread::{self, JoinHandle};

use io_uring::{opcode, squeue, types, IoUring};
use parking_lot::Condvar;

#[cfg(test)]
use super::extent_store_format::{parse_locator_hex, EXTENT_STORE_MAGIC};
use super::extent_store_format::{
    scan_extent_store_headers, ExtentStoreLiveIndex, ExtentStoreLocator, ExtentStoreRecordHeader,
    EXTENT_STORE_ALIGNMENT, EXTENT_STORE_HEADER_LEN, EXTENT_STORE_LOCATOR_PREFIX,
    EXTENT_STORE_RECORD_KIND_PACKED, EXTENT_STORE_RECORD_KIND_SINGLE,
};

const EXTENT_STORE_DENSE_COALESCE_MAX_VALUE_LEN: u64 = 4 * 1024;
// Records are allocated in alignment-sized slots, but only the header sector
// and the payload carry data. Sector-granular I/O keeps the zero gap between
// them, and the zero tail after the payload, off the media.
const EXTENT_STORE_WRITE_SECTOR_BYTES: u64 = 512;
const EXTENT_STORE_PACKED_BLOCK_TARGET_BYTES: u64 = 320 * 1024;
const EXTENT_STORE_PACKED_BLOCK_MAX_ENTRIES: u64 = 64;
const EXTENT_STORE_PACKED_BLOCK_MAX_PAYLOAD_BYTES: u64 = EXTENT_STORE_PACKED_BLOCK_TARGET_BYTES / 2;
const EXTENT_STORE_PACKED_ENTRY_INDEX_LEN: u64 = 24;
// The orphan sweep must journal the allocation generation. The header does
// not store it, and generation 0 is not a stand-in: delete dedup includes the
// generation, so a sentinel would miss a normal delete and apply it again.
// Direct I/O requires a fully aligned record. Payloads arriving from the
// cold-tier API are ordinary slices, so the worker may need a bounce buffer.
// Keep the default bounded, while allowing larger records through the existing
// environment override up to the hard 16 MiB ceiling.
const EXTENT_STORE_DIRECT_SCRATCH_MAX_RECORD_LEN: u64 = 16 * 1024 * 1024;
const EXTENT_STORE_DIRECT_SCRATCH_DEFAULT_MAX_RECORD_LEN: u64 =
    EXTENT_STORE_DIRECT_SCRATCH_MAX_RECORD_LEN;
const EXTENT_STORE_DIRECT_SCRATCH_DEFAULT_MAX_READ_LEN: u64 =
    EXTENT_STORE_DIRECT_SCRATCH_MAX_RECORD_LEN;
const EXTENT_STORE_DIRECT_SCRATCH_MAX_WRITE_BYTES_ENV: &str =
    "MC_STORE_RS_EXTENT_DIRECT_SCRATCH_MAX_WRITE_BYTES";
const EXTENT_STORE_DIRECT_READS_ENV: &str = "MC_STORE_RS_EXTENT_DIRECT_READS";
const EXTENT_STORE_DIRECT_SCRATCH_MAX_READ_BYTES_ENV: &str =
    "MC_STORE_RS_EXTENT_DIRECT_SCRATCH_MAX_READ_BYTES";
const EXTENT_STORE_TAIL_TRACE_MS_ENV: &str = "MC_STORE_RS_EXTENT_TAIL_TRACE_MS";
const EXTENT_STORE_PARALLEL_BUFFERED_READS_ENV: &str = "MC_STORE_RS_EXTENT_PARALLEL_BUFFERED_READS";
const EXTENT_STORE_PINNED_READS_ENV: &str = "MC_STORE_RS_EXTENT_PINNED_READS";
const EXTENT_STORE_PINNED_MIN_VALUE_BYTES_ENV: &str = "MC_STORE_RS_EXTENT_PINNED_MIN_VALUE_BYTES";
const EXTENT_STORE_PINNED_MAX_MMAP_SEGMENTS_ENV: &str =
    "MC_STORE_RS_EXTENT_PINNED_MAX_MMAP_SEGMENTS";
const EXTENT_STORE_PINNED_MAX_MMAP_BYTES_ENV: &str = "MC_STORE_RS_EXTENT_PINNED_MAX_MMAP_BYTES";
const EXTENT_STORE_PINNED_MAX_ACTIVE_REFS_ENV: &str = "MC_STORE_RS_EXTENT_PINNED_MAX_ACTIVE_REFS";
const EXTENT_STORE_PINNED_MAX_ACTIVE_BYTES_ENV: &str = "MC_STORE_RS_EXTENT_PINNED_MAX_ACTIVE_BYTES";
const EXTENT_STORE_PINNED_PREFETCH_ENV: &str = "MC_STORE_RS_EXTENT_PINNED_PREFETCH";
const EXTENT_STORE_PINNED_PREFETCH_MAX_GAP_BYTES: u64 = 64 * 1024;
const EXTENT_STORE_PINNED_COLD_ORDINARY_FALLBACK_ENV: &str =
    "MC_STORE_RS_EXTENT_PINNED_COLD_ORDINARY_FALLBACK";
const EXTENT_STORE_PINNED_COLD_ORDINARY_MAX_GAP_BYTES: u64 = 64 * 1024;
const EXTENT_STORE_PINNED_COLD_ORDINARY_MIN_BATCH_BYTES: u64 = 8 * 1024 * 1024;
const EXTENT_STORE_SEGMENT_PREALLOCATE_ENV: &str = "MC_STORE_RS_EXTENT_SEGMENT_PREALLOCATE";
const EXTENT_STORE_IO_RING_DEPTH_ENV: &str = "MC_STORE_RS_EXTENT_IO_RING_DEPTH";
const EXTENT_STORE_READ_IO_RING_DEPTH_ENV: &str = "MC_STORE_RS_EXTENT_READ_IO_RING_DEPTH";
const EXTENT_STORE_WRITE_IO_RING_DEPTH_ENV: &str = "MC_STORE_RS_EXTENT_WRITE_IO_RING_DEPTH";
const EXTENT_STORE_IO_WORKER_READ_PIPELINE_MAX_INFLIGHT_OPS_ENV: &str =
    "MC_STORE_RS_EXTENT_IO_WORKER_READ_MAX_INFLIGHT_OPS";
const EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_MAX_INFLIGHT_OPS_ENV: &str =
    "MC_STORE_RS_EXTENT_IO_WORKER_WRITE_MAX_INFLIGHT_OPS";
const EXTENT_STORE_IOURING_READS_ENV: &str = "MC_STORE_RS_EXTENT_IOURING_READS";
const EXTENT_STORE_DELETE_JOURNAL_MAGIC: u32 = 0x4d45_5344; // MESD
const EXTENT_STORE_DELETE_JOURNAL_VERSION: u16 = 1;
const EXTENT_STORE_DELETE_JOURNAL_RECORD_LEN: usize = 64;
const EXTENT_STORE_DELETE_JOURNAL_GROUP_COMMIT_MAX_RECORDS: usize = 256;
const EXTENT_STORE_DELETE_JOURNAL_MAX_PENDING_RECORDS: usize = 4096;
/// Collection window for one delete-journal group commit. Concurrent deletes
/// that arrive in this window share one write and sync. A delete that finds no
/// other record still waits out the window, so a shorter delay favors serial
/// latency and a longer delay favors sharing the sync.
const EXTENT_STORE_DELETE_JOURNAL_GROUP_COMMIT_DELAY: std::time::Duration =
    std::time::Duration::from_millis(5);
const DEFAULT_EXTENT_STORE_SEGMENT_SIZE: u64 = 1024 * 1024 * 1024;
const DEFAULT_EXTENT_STORE_EXPANSION_CHUNK_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_EXTENT_STORE_IO_WORKER_READ_PIPELINE_MAX_INFLIGHT_OPS: usize = 32;
const EXTENT_STORE_IO_WORKER_READ_PIPELINE_MAX_INFLIGHT_BYTES: usize = 128 * 1024 * 1024;
const EXTENT_STORE_IO_WORKER_READ_PIPELINE_WAIT_MIN: usize = 1;
const EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_MAX_INFLIGHT_OPS: usize = 32;
const EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_MAX_INFLIGHT_BYTES: usize = 64 * 1024 * 1024;
const EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_WAIT_MIN: usize = 1;
const EXTENT_STORE_IO_WORKER_READ_STARVATION: std::time::Duration =
    std::time::Duration::from_micros(200);
const EXTENT_STORE_IO_WORKER_WRITE_STARVATION: std::time::Duration =
    std::time::Duration::from_secs(1);
/// Maximum time a write may wait behind pending reads before being force-admitted.
/// Prevents write starvation under sustained restore read load while keeping reads
/// as the priority path.
const EXTENT_STORE_IO_PRIORITY_WRITE_MAX_WAIT: std::time::Duration =
    std::time::Duration::from_secs(2);
const EXTENT_STORE_IO_WORKER_FORCE_ASYNC_READ_BYTES: u32 = 1024 * 1024;
const EXTENT_STORE_IO_WORKER_FORCE_ASYNC_WRITE_BYTES: u32 = 1024 * 1024;
const EXTENT_STORE_IO_WORKER_MAX_WRITE_BATCH_BYTES: usize = 128 * 1024 * 1024;
const EXTENT_STORE_COALESCE_MAX_GAP: u64 = 4 * 1024;
const EXTENT_STORE_COALESCE_MAX_READ_BYTES: u64 = 1024 * 1024;
const EXTENT_STORE_COALESCE_MAX_READ_AMPLIFICATION_NUM: u64 = 2;
const EXTENT_STORE_COALESCE_MIN_READS: usize = 2;
const EXTENT_STORE_COALESCE_DIRECT_COMPATIBLE_MAX_VALUE_LEN: u64 = 64 * 1024;
const EXTENT_STORE_PACKED_SPAN_MAX_GAP: u64 = 0;
const EXTENT_STORE_PACKED_SPAN_MAX_READ_BYTES: u64 = 4 * 1024 * 1024;
const EXTENT_STORE_PACKED_SPAN_TARGET_READ_BYTES: u64 = 256 * 1024;
const EXTENT_STORE_PACKED_SPAN_MAX_READ_BYTES_ENV: &str =
    "MC_STORE_RS_EXTENT_PACKED_SPAN_MAX_READ_BYTES";
const EXTENT_STORE_PACKED_SPAN_MAX_READ_AMPLIFICATION_NUM: u64 = 2;
const EXTENT_STORE_PACKED_SPAN_MIN_BLOCKS: usize = 2;
const EXTENT_STORE_PACKED_BLOCK_READ_MAX_ENTRY_BYTES: u64 = 16 * 1024;
const EXTENT_STORE_PACKED_BLOCK_CHECKSUM_MAX_READ_BYTES: u64 = 64 * 1024;
const EXTENT_STORE_GENERIC_SPAN_ENABLED_ENV: &str = "MC_STORE_RS_EXTENT_GENERIC_SPAN_READS";
const EXTENT_STORE_GENERIC_SPAN_MAX_GAP: u64 = 4 * 1024;
const EXTENT_STORE_GENERIC_SPAN_MAX_READ_BYTES: u64 = 4 * 1024 * 1024;
const EXTENT_STORE_GENERIC_SPAN_MAX_VALUE_LEN: u64 = 4 * 1024 * 1024;
const EXTENT_STORE_GENERIC_SPAN_MAX_READ_AMPLIFICATION_NUM: u64 = 2;
const EXTENT_STORE_GENERIC_SPAN_MIN_READS: usize = 2;
const EXTENT_STORE_IO_WORKER_FIXED_FILE_SLOTS: u32 = 1024;
const EXTENT_STORE_IO_WORKER_FIXED_BUFFER_SLOTS: u32 = 128;
// Keep fixed-buffer registrations small enough that exhausting every slot
// cannot pin more than the write scratch budget. Larger aligned buffers still
// use O_DIRECT; they are simply submitted as normal (non-fixed) buffers.
const EXTENT_STORE_IO_WORKER_FIXED_BUFFER_MAX_BYTES: usize = 512 * 1024;
const EXTENT_STORE_RECORD_BUFFER_POOL_MAX_BYTES: usize = 64 * 1024 * 1024;
const EXTENT_STORE_RECORD_BUFFER_POOL_MAX_BUFFERS: usize = 16 * 1024;
const EXTENT_STORE_GDS_ENABLED_ENV: &str = "MC_STORE_RS_EXTENT_GDS_ENABLED";
const EXTENT_STORE_GDS_MIN_READ_SIZE_ENV: &str = "MC_STORE_RS_EXTENT_GDS_MIN_READ_SIZE";
const EXTENT_STORE_GDS_ALLOW_HOST_DST_ENV: &str = "MC_STORE_RS_EXTENT_GDS_ALLOW_HOST_DST";
const DEFAULT_EXTENT_STORE_GDS_MIN_READ_SIZE: usize = 1024 * 1024;
const IORING_REGISTER_FILES_UPDATE: libc::c_uint = 6;
const IORING_REGISTER_FILES2: libc::c_uint = 13;
const IORING_REGISTER_BUFFERS2: libc::c_uint = 15;
const IORING_REGISTER_BUFFERS_UPDATE: libc::c_uint = 16;
const EXTENT_STORE_FIXED_FILE_SKIP: RawFd = -1;

#[repr(C)]
#[derive(Default)]
struct ExtentStoreIoUringRsrcRegister {
    nr: u32,
    flags: u32,
    resv2: u64,
    data: u64,
    tags: u64,
}

#[repr(C)]
#[derive(Default)]
struct ExtentStoreIoUringRsrcUpdate {
    offset: u32,
    resv: u32,
    data: u64,
}

#[repr(C)]
#[derive(Default)]
struct ExtentStoreIoUringRsrcUpdate2 {
    offset: u32,
    resv: u32,
    data: u64,
    tags: u64,
    nr: u32,
    resv2: u32,
}

struct ExtentStoreEngine {
    root: ExtentStorePathBuf,
    sector_writes: bool,
    io: ExtentStoreIo,
    io_priority: ExtentStoreIoPriority,
    local_read_lanes: ExtentStoreLocalReadLanes,
    buffer_pool: std::sync::Arc<ExtentStoreBufferPool>,
    pinned_read_policy: ExtentStorePinnedReadPolicy,
    mmap_cache: std::sync::Arc<ExtentStoreMmapCache>,
    parallel_buffered_reads: ExtentStoreParallelBufferedReadPool,
    inner: Mutex<ExtentStoreEngineInner>,
    io_counters: std::sync::Arc<ExtentStoreIoCounters>,
}

enum ExtentStoreIo {
    WorkerPair(ExtentStoreIoWorkerPair),
    Blocking(Mutex<ExtentStoreBlockingIo>),
}

struct ExtentStoreBlockingIo;

struct ExtentStoreLocalReadLanes {
    gds: ExtentStoreGdsLane,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExtentStoreWriteLane {
    Direct,
    DirectScratch,
    Buffered,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExtentStoreLocalReadLane {
    GdsCuFile,
    IoUringDirect,
    IoUringDirectScratch,
    Buffered,
}

struct ExtentStoreGdsLane {
    config: ExtentStoreGdsConfig,
    backend: ExtentStoreGdsBackend,
    driver: Option<ExtentStoreCuFileDriver>,
}

struct ExtentStoreCuFileDriver;

#[cfg(feature = "gds")]
#[repr(C)]
#[derive(Clone, Copy)]
struct ExtentStoreCuFileError {
    err: i32,
    cu_err: i32,
}

#[cfg(feature = "gds")]
#[repr(C)]
struct ExtentStoreCuFileDescr {
    handle_type: i32,
    fd: RawFd,
    fs_ops: *mut c_void,
}

#[cfg(feature = "gds")]
type ExtentStoreCuFileHandle = *mut c_void;

#[derive(Clone, Copy)]
struct ExtentStoreGdsConfig {
    enabled: bool,
    min_read_size: usize,
    allow_host_destination: bool,
}

#[cfg(feature = "gds")]
struct ExtentStoreGdsBackend;

#[cfg(not(feature = "gds"))]
struct ExtentStoreGdsBackend;

#[cfg_attr(not(feature = "gds"), allow(dead_code))]
struct ExtentStoreGdsRead<'a> {
    file: &'a ExtentStoreFile,
    segment_id: u64,
    offset: u64,
    dst: &'a mut [u8],
}

#[derive(Clone, Copy)]
enum ExtentStoreGdsRejectReason {
    Disabled,
    Size,
    Alignment,
    HostDestination,
}

struct ExtentStoreIoWorker {
    queue: std::sync::Arc<ExtentStoreIoWorkerQueue>,
    scratch_arena: std::sync::Arc<ExtentStoreScratchArena>,
    counters: std::sync::Arc<ExtentStoreIoCounters>,
    handle: Mutex<Option<JoinHandle<()>>>,
    is_read: bool,
}

struct ExtentStoreIoWorkerPair {
    read_worker: ExtentStoreReadWorker,
    write_worker: ExtentStoreIoWorker,
}

struct ExtentStoreParallelBufferedReadPool {
    workers: Vec<ExtentStoreParallelBufferedReadWorker>,
}

struct ExtentStoreParallelBufferedReadWorker {
    queue: std::sync::Arc<ExtentStoreParallelBufferedReadQueue>,
    handle: Option<JoinHandle<()>>,
}

struct ExtentStoreParallelBufferedReadQueue {
    state: Mutex<ExtentStoreParallelBufferedReadState>,
    changed: Condvar,
}

#[derive(Default)]
struct ExtentStoreParallelBufferedReadState {
    request: Option<ExtentStoreParallelBufferedReadRequest>,
    shutdown: bool,
}

struct ExtentStoreParallelBufferedReadRequest {
    reads: Vec<ExtentStoreParallelBufferedRead>,
    completion: Sender<Vec<Result<()>>>,
}

struct ExtentStoreParallelBufferedRead {
    file: Arc<ExtentStoreFile>,
    offset: u64,
    dst: *mut u8,
    len: usize,
}

unsafe impl Send for ExtentStoreParallelBufferedRead {}

struct ExtentStoreIoWorkerQueue {
    state: Mutex<ExtentStoreIoWorkerState>,
    changed: Condvar,
    counters: std::sync::Arc<ExtentStoreIoCounters>,
    #[cfg(test)]
    fail_after_submit: AtomicBool,
}

#[derive(Default)]
struct ExtentStoreIoWorkerState {
    reads: VecDeque<ExtentStoreIoRequest>,
    writes: VecDeque<ExtentStoreIoRequest>,
    first_read_wait: Option<std::time::Instant>,
    first_write_wait: Option<std::time::Instant>,
    shutdown: bool,
}

struct ExtentStoreIoRequest {
    op: ExtentStoreIoOp,
    len: usize,
    completion: Sender<Result<usize>>,
    enqueue_time: std::time::Instant,
}

struct ExtentStoreIoSubmission {
    op: ExtentStoreIoOp,
    len: usize,
}

enum ExtentStoreReadBatchEntry {
    Single {
        index: usize,
    },
    Coalesced {
        group: ExtentStoreCoalescedReadGroup,
    },
}

struct ExtentStoreCoalescedReadGroup {
    span_start: u64,
    span_len: usize,
    indices: Vec<usize>,
    scratch: ExtentStoreScratchLease,
}

struct PackedExtentStoreReadBlock {
    segment_id: u64,
    offset: u64,
    record_len: u64,
    indices: Vec<usize>,
    packed_entry_count: usize,
}

struct PackedExtentStoreReadEntry {
    index: usize,
    value_offset: u64,
}

enum ExtentStoreIoOp {
    Read {
        fd: RawFd,
        buf: *mut u8,
        len: u32,
        offset: u64,
        fixed_file_key: Option<ExtentStoreFixedFileKey>,
        fixed_buffer: Option<u16>,
    },
    Write {
        fd: RawFd,
        buf: *const u8,
        len: u32,
        offset: u64,
        fixed_file_key: Option<ExtentStoreFixedFileKey>,
        fixed_buffer: Option<u16>,
    },
    Writev {
        fd: RawFd,
        iovecs: *const libc::iovec,
        len: u32,
        offset: u64,
        fixed_file_key: Option<ExtentStoreFixedFileKey>,
    },
    RegisterBuffer {
        buffer: *mut u8,
        len: usize,
        completion: Sender<Option<u16>>,
    },
    ReleaseBuffer {
        slot: u16,
        buffer: AlignedExtentStoreBuffer,
        completion: Sender<bool>,
    },
    Nop,
    UnregisterFile {
        key: ExtentStoreFixedFileKey,
    },
}

unsafe impl Send for ExtentStoreIoOp {}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum ExtentStoreFixedFileKey {
    Buffered(u64),
    Direct(u64),
}

impl ExtentStoreFixedFileKey {
    fn for_buffered(segment_id: u64) -> Self {
        Self::Buffered(segment_id)
    }

    fn for_direct(segment_id: u64) -> Self {
        Self::Direct(segment_id)
    }
}

struct ExtentStoreFixedBufferRegistry {
    free_slots: Vec<u16>,
    retired_buffers: Vec<AlignedExtentStoreBuffer>,
    legacy_sparse_buffers: bool,
    disabled: bool,
    counters: std::sync::Arc<ExtentStoreIoCounters>,
}

struct ExtentStoreFixedFileRegistry {
    slots_by_key: BTreeMap<ExtentStoreFixedFileKey, u32>,
    free_slots: Vec<u32>,
    sparse_files: Option<Vec<RawFd>>,
    disabled: bool,
    counters: std::sync::Arc<ExtentStoreIoCounters>,
}

struct ExtentStoreFixedFileGuard<'a> {
    ring: &'a mut IoUring,
    registry: Option<&'a mut ExtentStoreFixedFileRegistry>,
    fd: RawFd,
    fixed_file_key: Option<ExtentStoreFixedFileKey>,
}

#[path = "extent_store_io_worker.rs"]
mod extent_store_io_worker;
pub(super) use extent_store_io_worker::ExtentStoreBufferPool;
use extent_store_io_worker::{
    direct_reads_enabled, env_bool_default, env_u64, io_uring_unavailable, iouring_read_lane,
    iouring_reads_enabled, packed_block_entry_count, packed_span_max_read_bytes,
    pinned_cold_ordinary_fallback_enabled, pinned_prefetch_mode, read_io_worker_thread_count,
    read_pipeline_max_inflight_ops, segment_preallocate_enabled, submit_read_batch_io_worker,
    submit_write_batch_io_worker, ExtentStoreBufferLease, ExtentStoreBufferPoolState,
    ExtentStoreIoPriority, ExtentStoreIoPriorityPermit, ExtentStoreIoPriorityState,
    ExtentStoreIoWorkerPool, ExtentStoreReadWorker, ExtentStoreScratchArena,
    ExtentStoreScratchLease,
};
#[cfg(test)]
use extent_store_io_worker::{direct_scratch_read_len, ExtentStoreScratchArenaState};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ExtentStoreMaintenanceStats {
    live_bytes: u64,
    dead_bytes: u64,
    segment_count: u64,
}

/// Counters for one orphan sweep pass over extent store segments.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct ExtentStoreOrphanSweepStats {
    pub(super) scanned_segments: u64,
    scanned_records: u64,
    pub(super) reclaimed_records: u64,
    pub(super) reclaimed_bytes: u64,
    pub(super) unlinked_segments: u64,
    pub(super) skipped_segments: u64,
    /// Entries left in place because a referenced packed block and its on-disk
    /// index disagree. The next pass retries once metadata settles.
    pub(super) deferred_records: u64,
}

/// Generates `ExtentStoreIoCounters` (atomic) and `ExtentStoreIoStats` (snapshot) from a single
/// field list.  Each field is either a `counter` (cumulative, delta uses saturating_sub) or a
/// `gauge` (point-in-time, delta copies self).
macro_rules! extent_store_io_counters {
    ($(($field:ident, $kind:ident)),* $(,)?) => {
        #[derive(Default)]
        struct ExtentStoreIoCounters {
            $($field: AtomicU64,)*
        }

        #[cfg_attr(not(test), allow(dead_code))]
        #[derive(Clone, Copy, Default)]
        struct ExtentStoreIoStats {
            $($field: u64,)*
        }

        impl ExtentStoreIoCounters {
            fn snapshot(&self) -> ExtentStoreIoStats {
                ExtentStoreIoStats {
                    $($field: self.$field.load(AtomicOrdering::Relaxed),)*
                }
            }
        }

        #[cfg_attr(not(test), allow(dead_code))]
        impl ExtentStoreIoStats {
            fn delta_since(self, previous: Self) -> Self {
                Self {
                    $($field: extent_store_io_counters!(@delta_val $kind, self, previous, $field),)*
                }
            }

            fn to_profiling_pairs(self) -> Vec<(&'static str, u64)> {
                vec![
                    $((stringify!($field), self.$field),)*
                ]
            }
        }
    };
    (@delta_val counter, $this:expr, $prev:expr, $field:ident) => {
        $this.$field.saturating_sub($prev.$field)
    };
    (@delta_val gauge, $this:expr, $prev:expr, $field:ident) => {
        $this.$field
    };
}

extent_store_io_counters! {
    (segment_rollover_ops, counter),
    (segment_rollover_us, counter),
    (segment_rollover_max_us, gauge),
    (buffered_write_blocking_batches, counter),
    (buffered_write_blocking_bytes, counter),
    (direct_write_ops, counter),
    (direct_scratch_write_ops, counter),
    (buffered_write_ops, counter),
    (direct_read_ops, counter),
    (direct_read_bytes, counter),
    (direct_scratch_read_ops, counter),
    (direct_scratch_read_bytes, counter),
    (buffered_read_ops, counter),
    (buffered_read_bytes, counter),
    (scratch_alloc_ops, counter),
    (scratch_alloc_bytes, counter),
    (scratch_reuse_ops, counter),
    (scratch_reuse_bytes, counter),
    (scratch_pool_buffers, gauge),
    (scratch_pool_bytes, gauge),
    (worker_read_batches, counter),
    (worker_read_batch_ops, counter),
    (worker_read_batch_bytes, counter),
    (worker_write_batches, counter),
    (worker_write_batch_ops, counter),
    (worker_write_batch_bytes, counter),
    (worker_write_byte_limited_turns, counter),
    (worker_write_byte_limited_ops, counter),
    (worker_write_byte_limited_bytes, counter),
    (worker_read_preempted_for_write, counter),
    (worker_write_preempted_for_read, counter),
    (worker_read_starvation_turns, counter),
    (worker_write_starvation_turns, counter),
    (worker_read_queue_depth, gauge),
    (worker_write_queue_depth, gauge),
    (fixed_file_table_init_success, gauge),
    (fixed_file_table_init_failure, gauge),
    (fixed_file_sparse_table_init_success, gauge),
    (fixed_file_sparse_table_init_failure, gauge),
    (fixed_file_array_table_init_success, gauge),
    (fixed_file_array_table_init_failure, gauge),
    (fixed_file_register_success, counter),
    (fixed_file_register_failure, counter),
    (fixed_file_slot_exhaustions, counter),
    (fixed_file_hit_ops, counter),
    (fixed_file_last_errno, gauge),
    (fixed_file_update_last_errno, gauge),
    (fixed_buffer_table_init_success, gauge),
    (fixed_buffer_table_init_failure, gauge),
    (fixed_buffer_sparse_table_init_success, gauge),
    (fixed_buffer_sparse_table_init_failure, gauge),
    (fixed_buffer_array_table_init_success, gauge),
    (fixed_buffer_array_table_init_failure, gauge),
    (fixed_buffer_register_success, counter),
    (fixed_buffer_register_failure, counter),
    (fixed_buffer_slot_exhaustions, counter),
    (fixed_buffer_last_errno, gauge),
    (fixed_buffer_update_last_errno, gauge),
    (read_fixed_ops, counter),
    (write_fixed_ops, counter),
    (raw_fd_fallback_ops, counter),
    (coalesced_read_groups, counter),
    (coalesced_logical_reads, counter),
    (coalesced_requested_bytes, counter),
    (coalesced_physical_bytes, counter),
    (coalesced_gap_bytes, counter),
    (gds_read_ops, counter),
    (gds_read_bytes, counter),
    (gds_submit_error_ops, counter),
    (gds_alignment_reject_ops, counter),
    (gds_size_reject_ops, counter),
    (gds_disabled_reject_ops, counter),
    (gds_host_destination_reject_ops, counter),
    (gds_fallback_to_iouring_ops, counter),
    (gds_lane_degraded_ops, counter),
    (pinned_read_ops, counter),
    (pinned_read_bytes, counter),
    (pinned_fallback_disabled_ops, counter),
    (pinned_fallback_below_min_value_ops, counter),
    (pinned_fallback_quota_exceeded_ops, counter),
    (pinned_fallback_mapping_too_short_ops, counter),
    (pinned_fallback_mmap_failed_ops, counter),
    (pinned_fallback_unsupported_locator_ops, counter),
    (pinned_fallback_cold_ordinary_ops, counter),
    (mmap_cache_hit_ops, counter),
    (mmap_cache_miss_ops, counter),
    (mmap_active_segments, gauge),
    (mmap_cache_bytes, gauge),
    (mmap_create_ops, counter),
    (mmap_create_failures, counter),
    (pinned_payload_active_refs, gauge),
    (pinned_payload_active_bytes, gauge),
    (pinned_payload_ref_created_ops, counter),
    (pinned_payload_ref_dropped_ops, counter),
}

impl ExtentStoreIoPriority {
    fn new() -> Self {
        Self {
            state: Mutex::new(ExtentStoreIoPriorityState::default()),
            changed: Condvar::new(),
        }
    }

    fn enter_read(&self) -> ExtentStoreIoPriorityPermit<'_> {
        let mut state = self.state.lock();
        state.waiting_reads = state.waiting_reads.saturating_add(1);
        // Read-priority: reads only wait for an active write to finish.
        // They do NOT wait for waiting_writes, so offload writes cannot block
        // restore reads from reaching the io_uring worker.
        let needs_wait = state.active_write;
        let t_wait = if needs_wait {
            Some(std::time::Instant::now())
        } else {
            None
        };
        while state.active_write {
            self.changed.wait(&mut state);
        }
        state.waiting_reads = state.waiting_reads.saturating_sub(1);
        state.active_reads = state.active_reads.saturating_add(1);
        drop(state);
        if let Some(t_wait) = t_wait {
            let elapsed = t_wait.elapsed();
            crate::observability::registry::record_io_priority_wait("read", elapsed);
            let wait_ms = elapsed.as_secs_f64() * 1000.0;
            if wait_ms > 1.0 {
                warn!("io_priority_read_wait: wait_ms={wait_ms:.3}",);
            }
        }
        ExtentStoreIoPriorityPermit::Read(self)
    }

    fn enter_write(&self) -> ExtentStoreIoPriorityPermit<'_> {
        let mut state = self.state.lock();
        state.waiting_writes = state.waiting_writes.saturating_add(1);
        // Write yields to waiting reads: writes wait until no active_write,
        // no active_reads, AND no waiting_reads.  This ensures restore reads
        // are never blocked by queued offload writes.
        //
        // Anti-starvation: if the write waits longer than WRITE_MAX_WAIT,
        // it falls back to only waiting for active_write (same as a read),
        // so offload writes are guaranteed forward progress.
        let needs_wait = state.active_write || state.active_reads != 0 || state.waiting_reads != 0;
        let t_wait = if needs_wait {
            Some(std::time::Instant::now())
        } else {
            None
        };
        let deadline = std::time::Instant::now() + EXTENT_STORE_IO_PRIORITY_WRITE_MAX_WAIT;
        while state.active_write || state.active_reads != 0 || state.waiting_reads != 0 {
            let now = std::time::Instant::now();
            if now >= deadline {
                // Write starvation timeout: fall back to waiting for active_write only,
                // granting the write the same priority as a read.
                while state.active_write {
                    self.changed.wait(&mut state);
                }
                break;
            }
            let remaining = deadline - now;
            self.changed.wait_for(&mut state, remaining);
        }
        state.waiting_writes = state.waiting_writes.saturating_sub(1);
        state.active_write = true;
        drop(state);
        if let Some(t_wait) = t_wait {
            let elapsed = t_wait.elapsed();
            crate::observability::registry::record_io_priority_wait("write", elapsed);
            let wait_ms = elapsed.as_secs_f64() * 1000.0;
            if wait_ms > 1.0 {
                warn!("io_priority_write_wait: wait_ms={wait_ms:.3}",);
            }
        }
        ExtentStoreIoPriorityPermit::Write(self)
    }

    fn exit_read(&self) {
        let mut state = self.state.lock();
        state.active_reads = state.active_reads.saturating_sub(1);
        if state.active_reads == 0 {
            self.changed.notify_all();
        }
    }

    fn exit_write(&self) {
        let mut state = self.state.lock();
        state.active_write = false;
        self.changed.notify_all();
    }
}

impl Drop for ExtentStoreIoPriorityPermit<'_> {
    fn drop(&mut self) {
        match self {
            Self::Read(priority) => priority.exit_read(),
            Self::Write(priority) => priority.exit_write(),
        }
    }
}

impl ExtentStoreBufferPool {
    pub(super) fn new_untracked(max_bytes: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self::new_with_max_bytes(
            std::sync::Arc::new(ExtentStoreIoCounters::default()),
            max_bytes,
        ))
    }

    fn new(counters: std::sync::Arc<ExtentStoreIoCounters>) -> Self {
        Self::new_with_max_bytes(counters, EXTENT_STORE_RECORD_BUFFER_POOL_MAX_BYTES)
    }

    fn new_with_max_bytes(
        counters: std::sync::Arc<ExtentStoreIoCounters>,
        max_bytes: usize,
    ) -> Self {
        Self {
            state: Mutex::new(ExtentStoreBufferPoolState {
                buffers: Vec::new(),
                allocated_bytes: 0,
            }),
            max_bytes,
            counters,
        }
    }

    pub(super) fn lease(self: &std::sync::Arc<Self>, len: usize) -> Result<ExtentStoreBufferLease> {
        if len > self.max_bytes {
            return Err(StoreError::Backpressure(format!(
                "extent store record buffer {len} exceeds pool budget {}",
                self.max_bytes
            )));
        }
        let mut state = self.state.lock();
        let max_reuse_len = if len == 0 { 0 } else { len.saturating_mul(2) };
        let reusable = state
            .buffers
            .iter()
            .enumerate()
            .filter(|(_, buffer)| buffer.len() >= len && buffer.len() <= max_reuse_len)
            .min_by_key(|(_, buffer)| buffer.len())
            .map(|(index, _)| index);
        let buffer = if let Some(index) = reusable {
            Some(state.buffers.swap_remove(index))
        } else {
            while state.allocated_bytes.saturating_add(len) > self.max_bytes
                && !state.buffers.is_empty()
            {
                let index = state
                    .buffers
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, buffer)| buffer.len())
                    .map(|(index, _)| index)
                    .expect("record buffer pool checked non-empty");
                let buffer = state.buffers.swap_remove(index);
                state.allocated_bytes = state.allocated_bytes.saturating_sub(buffer.len());
            }
            if state.allocated_bytes.saturating_add(len) > self.max_bytes {
                return Err(StoreError::Backpressure(format!(
                    "extent store record buffer pool budget {} is fully leased",
                    self.max_bytes
                )));
            }
            state.allocated_bytes = state.allocated_bytes.saturating_add(len);
            None
        };
        drop(state);
        let buffer = match buffer {
            Some(buffer) => {
                self.counters.record_scratch_reuse(len);
                buffer
            }
            None => {
                self.counters.record_scratch_alloc(len);
                match AlignedExtentStoreBuffer::uninitialized(len) {
                    Ok(buffer) => buffer,
                    Err(error) => {
                        let mut state = self.state.lock();
                        state.allocated_bytes = state.allocated_bytes.saturating_sub(len);
                        return Err(error);
                    }
                }
            }
        };
        Ok(ExtentStoreBufferLease {
            buffer: Some(buffer),
            len,
            pool: self.clone(),
        })
    }

    fn release(&self, buffer: AlignedExtentStoreBuffer) {
        let mut state = self.state.lock();
        if state.buffers.len() < EXTENT_STORE_RECORD_BUFFER_POOL_MAX_BUFFERS {
            state.buffers.push(buffer);
        } else {
            state.allocated_bytes = state.allocated_bytes.saturating_sub(buffer.len());
        }
    }
}

impl Deref for ExtentStoreScratchLease {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.buffer
            .as_ref()
            .expect("leased extent store scratch buffer should be present")
    }
}

impl DerefMut for ExtentStoreScratchLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.buffer
            .as_mut()
            .expect("leased extent store scratch buffer should be present")
    }
}

impl Drop for ExtentStoreScratchLease {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take() {
            self.arena.release(buffer, self.fixed_slot.take());
        }
    }
}

impl ExtentStoreBufferLease {
    fn set_len(&mut self, len: usize) -> Result<()> {
        let capacity = self
            .buffer
            .as_ref()
            .expect("leased extent store pooled buffer should be present")
            .len();
        if len > capacity {
            return Err(StoreError::InvalidState(format!(
                "extent store pooled buffer length {len} exceeds capacity {capacity}"
            )));
        }
        self.len = len;
        Ok(())
    }
}

impl Deref for ExtentStoreBufferLease {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        let buffer = self
            .buffer
            .as_ref()
            .expect("leased extent store pooled buffer should be present");
        &buffer[..self.len]
    }
}

impl DerefMut for ExtentStoreBufferLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        let buffer = self
            .buffer
            .as_mut()
            .expect("leased extent store pooled buffer should be present");
        &mut buffer[..self.len]
    }
}

impl Drop for ExtentStoreBufferLease {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take() {
            self.pool.release(buffer);
        }
    }
}

struct ExtentStoreEngineInner {
    segment_size: u64,
    active_segment_id: u64,
    active_offset: u64,
    generation: u64,
    segments: BTreeMap<u64, ExtentStoreSegment>,
    free_extents: ExtentStoreFreeExtents,
    pending_deletes: BTreeMap<(u64, u64, u64), ExtentStorePendingDelete>,
    delete_journal: Arc<ExtentStoreDeleteJournal>,
    // Segments are frozen while the orphan sweep reads them, so a reused
    // extent cannot be written underneath the scan.
    sweeping_segments: BTreeSet<u64>,
    orphan_sweep_cursor: u64,
}

struct ExtentStoreSegment {
    file: Arc<ExtentStoreFile>,
    direct_file: Option<Arc<ExtentStoreFile>>,
    path: ExtentStorePathBuf,
    // Actual file length at open time. In non-preallocated mode this becomes
    // the logical allocation watermark until writes extend the file.
    allocated_len: u64,
    live_bytes: u64,
    dead_bytes: u64,
    deleted_extents: BTreeSet<ExtentStoreDeletedExtent>,
    packed_blocks: BTreeMap<(u64, u64), PackedBlockLiveState>,
    // Payload checksum mismatches found during recovery. The slot stays occupied,
    // so an append cannot land on it, and reads treat the payload as absent.
    // Delete removes the mark and only then returns the slot to the free list.
    corrupt_records: BTreeSet<(u64, u64)>,
    // Allocation generation of the latest record this process placed at each
    // offset. Headers do not store it. The sweep uses this value, or a
    // generation already recorded by delete, and skips anything else.
    allocation_generations: BTreeMap<u64, u64>,
    // Allocation time of the last record placed in this segment. The orphan
    // sweep freezes a segment only when this predates its grace cutoff, so a
    // write that took a free extent but has not landed yet is never scanned.
    last_allocated_at: std::time::SystemTime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct ExtentStoreDeletedExtent {
    offset: u64,
    len: u64,
    generation: u64,
}

#[derive(Default)]
struct ExtentStorePendingDelete {
    waiters: usize,
    free_extent: bool,
}

// Keep reuse exact-size for now: recovery still scans segment records linearly,
// so splitting a freed record would create an unparsable hole without a new
// padding/free-record format.
#[derive(Default)]
struct ExtentStoreFreeExtents {
    exact_offsets_by_len: BTreeMap<u64, BTreeSet<(u64, u64)>>,
}

impl ExtentStoreFreeExtents {
    fn insert_exact(&mut self, segment_id: u64, offset: u64, len: u64) {
        if len == 0 {
            return;
        }
        self.exact_offsets_by_len
            .entry(len)
            .or_default()
            .insert((segment_id, offset));
    }

    fn take_exact_aligned(&mut self, len: u64) -> Option<(u64, u64)> {
        self.take_exact_aligned_excluding(len, &BTreeSet::new())
    }

    /// Same as [`Self::take_exact_aligned`], but never hands out an extent that
    /// belongs to one of the excluded segments. The orphan sweep freezes a
    /// segment this way while it scans it.
    fn take_exact_aligned_excluding(
        &mut self,
        len: u64,
        excluded_segments: &BTreeSet<u64>,
    ) -> Option<(u64, u64)> {
        let offsets = self.exact_offsets_by_len.get_mut(&len)?;
        // Legacy dense records can leave free extents at unaligned offsets.
        // Reusing one for a new aligned record would silently force that write
        // back to the buffered fd, so keep it until the whole segment is dead.
        let key = offsets
            .iter()
            .find(|(segment_id, offset)| {
                is_aligned_u64(*offset) && !excluded_segments.contains(segment_id)
            })
            .copied()?;
        offsets.remove(&key);
        if offsets.is_empty() {
            self.exact_offsets_by_len.remove(&len);
        }
        Some(key)
    }

    fn remove_segment(&mut self, segment_id: u64) {
        self.exact_offsets_by_len.retain(|_, offsets| {
            offsets.retain(|(free_segment_id, _)| *free_segment_id != segment_id);
            !offsets.is_empty()
        });
    }
}

#[derive(Clone, Copy)]
struct ExtentStorePinnedReadPolicy {
    enabled: bool,
    min_value_bytes: usize,
    max_mmap_segments: usize,
    max_mmap_bytes: u64,
    max_active_refs: u64,
    max_active_bytes: u64,
}

impl ExtentStorePinnedReadPolicy {
    fn from_env() -> Self {
        Self {
            enabled: env_bool_default(EXTENT_STORE_PINNED_READS_ENV, true),
            min_value_bytes: env_u64(EXTENT_STORE_PINNED_MIN_VALUE_BYTES_ENV, 128 * 1024) as usize,
            max_mmap_segments: env_u64(EXTENT_STORE_PINNED_MAX_MMAP_SEGMENTS_ENV, 256) as usize,
            max_mmap_bytes: env_u64(
                EXTENT_STORE_PINNED_MAX_MMAP_BYTES_ENV,
                32 * 1024 * 1024 * 1024,
            ),
            max_active_refs: env_u64(EXTENT_STORE_PINNED_MAX_ACTIVE_REFS_ENV, 8192),
            max_active_bytes: env_u64(
                EXTENT_STORE_PINNED_MAX_ACTIVE_BYTES_ENV,
                8 * 1024 * 1024 * 1024,
            ),
        }
    }
}

#[derive(Default)]
struct ExtentStoreMmapCache {
    mappings: Mutex<BTreeMap<u64, std::sync::Arc<ExtentStoreMmap>>>,
}

struct ExtentStoreMmap {
    ptr: NonNull<u8>,
    len: usize,
    _file: Arc<ExtentStoreFile>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExtentStorePinnedPrefetchMode {
    Disabled,
    Fadvise,
    Readahead,
    Madvise,
    Touch,
}

unsafe impl Send for ExtentStoreMmap {}
unsafe impl Sync for ExtentStoreMmap {}

impl ExtentStoreMmap {
    fn map(file: Arc<ExtentStoreFile>, len: usize) -> Result<Self> {
        if len == 0 {
            return Err(StoreError::InvalidState(
                "extent store segment mmap length is zero".to_string(),
            ));
        }
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(StoreError::Transport(format!(
                "extent store segment mmap failed: {}",
                io::Error::last_os_error()
            )));
        }
        Ok(Self {
            ptr: NonNull::new(ptr.cast::<u8>()).expect("mmap should not return null"),
            len,
            _file: file,
        })
    }

    fn slice(&self, offset: usize, len: usize) -> Result<&[u8]> {
        if offset > self.len || len > self.len - offset {
            return Err(StoreError::InvalidState(
                "extent store mmap slice exceeds segment bounds".to_string(),
            ));
        }
        Ok(unsafe { std::slice::from_raw_parts(self.ptr.as_ptr().add(offset), len) })
    }
}

impl Drop for ExtentStoreMmap {
    fn drop(&mut self) {
        let _ = unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
    }
}

struct ExtentStoreMmapPayloadRef {
    mapping: std::sync::Arc<ExtentStoreMmap>,
    counters: std::sync::Arc<ExtentStoreIoCounters>,
    offset: usize,
    len: usize,
}

struct ExtentStorePooledPayloadRef {
    buffer: ExtentStoreBufferLease,
    counters: std::sync::Arc<ExtentStoreIoCounters>,
}

unsafe impl Sync for ExtentStorePooledPayloadRef {}

impl ColdPayloadRefData for ExtentStoreMmapPayloadRef {
    fn as_slice(&self) -> &[u8] {
        self.mapping
            .slice(self.offset, self.len)
            .expect("validated mmap payload slice should remain in bounds")
    }
}

impl ColdPayloadRefData for ExtentStorePooledPayloadRef {
    fn as_slice(&self) -> &[u8] {
        &self.buffer
    }
}

impl Drop for ExtentStoreMmapPayloadRef {
    fn drop(&mut self) {
        self.counters.record_pinned_payload_drop(self.len);
    }
}

impl Drop for ExtentStorePooledPayloadRef {
    fn drop(&mut self) {
        self.counters.record_pinned_payload_drop(self.buffer.len());
    }
}

struct PackedBlockLiveState {
    entry_count: u32,
    live_count: u32,
    live_value_bytes: u64,
    dead_value_bytes: u64,
}

struct ExtentStoreDeleteJournal {
    state: Mutex<ExtentStoreDeleteJournalState>,
    commit_cv: Condvar,
}

struct ExtentStoreDeleteJournalState {
    file: Option<ExtentStoreFile>,
    pending: Vec<(u64, [u8; EXTENT_STORE_DELETE_JOURNAL_RECORD_LEN])>,
    next_sequence: u64,
    durable_sequence: u64,
    failed_through_sequence: u64,
    last_error: Option<String>,
    /// Sticky failure. A later successful batch must not move the durable
    /// watermark past sequences whose records were discarded.
    terminal_error: Option<String>,
    flushing: bool,
    commit_delay: std::time::Duration,
    #[cfg(test)]
    fail_next_persists: u32,
    #[cfg(test)]
    committed_batch_sizes: Vec<usize>,
    #[cfg(test)]
    leader_elections: u64,
}

struct ExtentStoreWrite<'a> {
    logical_locator: &'a str,
    payload: &'a [u8],
    checksum: Option<u64>,
}

struct EncodedExtentStoreRecord<'a> {
    value_offset: u64,
    value_len: u64,
    record_len: u64,
    entry_count: u32,
    prefix: ExtentStoreBufferLease,
    payload: EncodedExtentStorePayload<'a>,
    suffix_padding: ExtentStoreBufferLease,
    /// Sector-granular layout: the header chunk and the payload chunk are
    /// written separately, so the padding around them never reaches the disk.
    sector_writes: bool,
    /// Prefix bytes carrying the header (and packed index), rounded up to the
    /// write granularity.
    header_len: usize,
    /// Payload bytes rounded up to the write granularity.
    payload_written_len: usize,
}

enum EncodedExtentStorePayload<'a> {
    Borrowed(&'a [u8]),
    BorrowedSlices(Vec<&'a [u8]>),
}

#[derive(Clone, Copy)]
enum ExtentStorePinnedFallbackReason {
    Disabled,
    BelowMinValue,
    QuotaExceeded,
    MappingTooShort,
    MmapFailed,
    UnsupportedLocator,
    ColdOrdinary,
}

enum ExtentStoreWriteBuffers {
    Iovecs(Vec<libc::iovec>),
    Direct(ExtentStoreScratchRecord),
}

#[cfg_attr(not(test), allow(dead_code))]
struct ExtentStoreScratchRecord {
    buffer: ExtentStoreScratchLease,
    record_len: usize,
}

struct ReservedExtentStoreWrite<'a> {
    locator: ExtentStoreLocator,
    result_locators: Vec<(usize, ExtentStoreLocator)>,
    file: Arc<ExtentStoreFile>,
    direct_file: Option<Arc<ExtentStoreFile>>,
    record: EncodedExtentStoreRecord<'a>,
}

struct ExtentStoreRead<'a> {
    locator: &'a str,
    expected_len: u64,
    dst: &'a mut [u8],
    allow_intermediate_buffer: bool,
    allow_padded_direct_read: bool,
}

struct ReservedExtentStoreRead<'a> {
    locator: ExtentStoreLocator,
    file: Arc<ExtentStoreFile>,
    direct_file: Option<Arc<ExtentStoreFile>>,
    dst: &'a mut [u8],
    allow_intermediate_buffer: bool,
    allow_padded_direct_read: bool,
    is_live_packed_block: bool,
}

struct ExtentStoreRawRead<'a> {
    file: &'a Arc<ExtentStoreFile>,
    fixed_file_key: ExtentStoreFixedFileKey,
    is_direct: bool,
    offset: u64,
    dst: &'a mut [u8],
}

enum PackedExtentStoreReadUnit {
    Span {
        blocks: Vec<PackedExtentStoreReadBlock>,
        span_start: u64,
        span_end: u64,
    },
    SingleBlock(PackedExtentStoreReadBlock),
}

impl PackedExtentStoreReadUnit {
    fn read_offset(&self) -> u64 {
        match self {
            Self::Span { span_start, .. } => *span_start,
            Self::SingleBlock(block) => block.offset,
        }
    }

    fn read_len(&self) -> usize {
        match self {
            Self::Span {
                span_start,
                span_end,
                ..
            } => (*span_end - *span_start) as usize,
            Self::SingleBlock(block) => block.record_len as usize,
        }
    }

    fn first_read_index(&self) -> usize {
        match self {
            Self::Span { blocks, .. } => blocks[0].indices[0],
            Self::SingleBlock(block) => block.indices[0],
        }
    }

    fn mark_ok(&self, completed: &mut [bool]) {
        match self {
            Self::Span { blocks, .. } => {
                for block in blocks {
                    for index in &block.indices {
                        completed[*index] = true;
                    }
                }
            }
            Self::SingleBlock(block) => {
                for index in &block.indices {
                    completed[*index] = true;
                }
            }
        }
    }

    fn mark_error(&self, completed: &mut [bool], results: &mut [Result<()>], error: &StoreError) {
        match self {
            Self::Span { blocks, .. } => {
                for block in blocks {
                    for index in &block.indices {
                        completed[*index] = true;
                        results[*index] = Err(error.clone());
                    }
                }
            }
            Self::SingleBlock(block) => {
                for index in &block.indices {
                    completed[*index] = true;
                    results[*index] = Err(error.clone());
                }
            }
        }
    }
}

struct ReservedExtentStorePinnedRead {
    index: usize,
    locator: ExtentStoreLocator,
    file: Arc<ExtentStoreFile>,
    segment_len: usize,
    packed: bool,
}

type ExtentStoreReadFiles = (
    Arc<ExtentStoreFile>,
    Option<Arc<ExtentStoreFile>>,
    bool,
    bool,
);
type ReservedExtentStoreReadWithFiles = (
    usize,
    ExtentStoreLocator,
    Arc<ExtentStoreFile>,
    Option<Arc<ExtentStoreFile>>,
    bool,
    bool,
);

impl ExtentStoreEngine {
    #[cfg(test)]
    fn new(root: impl Into<ExtentStorePathBuf>) -> Result<Self> {
        Self::new_with_segment_size(root, DEFAULT_EXTENT_STORE_SEGMENT_SIZE)
    }

    fn new_with_segment_size(
        root: impl Into<ExtentStorePathBuf>,
        segment_size: u64,
    ) -> Result<Self> {
        let root = root.into();
        let segments_dir = root.join("segments");
        std::fs::create_dir_all(&segments_dir).map_err(|error| {
            StoreError::Transport(format!(
                "failed to create extent store segment directory {}: {error}",
                segments_dir.display()
            ))
        })?;
        let sector_writes = extent_store_sector_writes_supported(&segments_dir);
        let inner = recover_extent_store_segments(&root, segment_size.max(EXTENT_STORE_ALIGNMENT))?;
        let io_counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let buffer_pool = std::sync::Arc::new(ExtentStoreBufferPool::new(io_counters.clone()));
        let default_ring_depth =
            env_u64(EXTENT_STORE_IO_RING_DEPTH_ENV, 256).clamp(32, 4096) as u32;
        let read_ring_depth = env_u64(
            EXTENT_STORE_READ_IO_RING_DEPTH_ENV,
            default_ring_depth as u64,
        )
        .clamp(32, 4096) as u32;
        let write_ring_depth = env_u64(
            EXTENT_STORE_WRITE_IO_RING_DEPTH_ENV,
            default_ring_depth as u64,
        )
        .clamp(32, 4096) as u32;
        let read_pool_threads = read_io_worker_thread_count();
        let io = match (
            IoUring::new(read_ring_depth),
            IoUring::new(write_ring_depth),
        ) {
            (Ok(read_ring), Ok(write_ring)) => {
                let read_worker = if read_pool_threads > 1 {
                    // Pool creates its own rings; drop the probe ring.
                    drop(read_ring);
                    ExtentStoreReadWorker::Pool(ExtentStoreIoWorkerPool::new(
                        read_ring_depth,
                        read_pool_threads,
                        io_counters.clone(),
                        "extent-store-io-read-pool",
                    ))
                } else {
                    ExtentStoreReadWorker::Single(ExtentStoreIoWorker::new(
                        read_ring,
                        io_counters.clone(),
                        "extent-store-io-read",
                        true,
                    ))
                };
                let write_worker = ExtentStoreIoWorker::new(
                    write_ring,
                    io_counters.clone(),
                    "extent-store-io-write",
                    false,
                );
                ExtentStoreIo::WorkerPair(ExtentStoreIoWorkerPair {
                    read_worker,
                    write_worker,
                })
            }
            (Err(error), _) | (_, Err(error)) if io_uring_unavailable(&error) => {
                warn!(
                    error = %error,
                    "extent store io_uring unavailable; falling back to blocking pread/pwrite"
                );
                ExtentStoreIo::Blocking(Mutex::new(ExtentStoreBlockingIo))
            }
            (Err(error), _) | (_, Err(error)) => {
                return Err(StoreError::Transport(format!(
                    "failed to create extent store io_uring: {error}"
                )))
            }
        };
        Ok(Self {
            root,
            sector_writes,
            io,
            io_priority: ExtentStoreIoPriority::new(),
            local_read_lanes: ExtentStoreLocalReadLanes::from_env(&io_counters),
            buffer_pool,
            pinned_read_policy: ExtentStorePinnedReadPolicy::from_env(),
            mmap_cache: std::sync::Arc::new(ExtentStoreMmapCache::default()),
            parallel_buffered_reads: ExtentStoreParallelBufferedReadPool::from_env(),
            inner: Mutex::new(inner),
            io_counters,
        })
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn io_stats(&self) -> ExtentStoreIoStats {
        self.io_counters.snapshot()
    }

    fn maintenance_stats(&self) -> ExtentStoreMaintenanceStats {
        let inner = self.inner.lock();
        inner.segments.values().fold(
            ExtentStoreMaintenanceStats::default(),
            |mut stats, segment| {
                stats.live_bytes = stats.live_bytes.saturating_add(segment.live_bytes);
                stats.dead_bytes = stats.dead_bytes.saturating_add(segment.dead_bytes);
                stats.segment_count = stats.segment_count.saturating_add(1);
                stats
            },
        )
    }

    fn put(&self, logical_locator: &str, payload: &[u8]) -> Result<String> {
        self.put_batch(&[ExtentStoreWrite {
            logical_locator,
            payload,
            checksum: None,
        }])
        .into_iter()
        .next()
        .unwrap_or_else(|| {
            Err(StoreError::InvalidState(
                "empty extent store put result".to_string(),
            ))
        })
    }

    fn put_batch(&self, writes: &[ExtentStoreWrite<'_>]) -> Vec<Result<String>> {
        self.put_batch_profiled(writes, &mut |_, _| {})
    }

    fn put_batch_profiled(
        &self,
        writes: &[ExtentStoreWrite<'_>],
        record_stage: &mut dyn FnMut(&'static str, std::time::Duration),
    ) -> Vec<Result<String>> {
        if writes.is_empty() {
            return Vec::new();
        }
        let mut results = Vec::with_capacity(writes.len());
        let mut start = 0usize;
        while start < writes.len() {
            let mut end = start;
            let mut physical_bytes = 0u64;
            while end < writes.len() {
                let write = &writes[end];
                let minimum_value_offset =
                    EXTENT_STORE_HEADER_LEN as u64 + write.logical_locator.len() as u64;
                let estimated = align_up(
                    align_up(minimum_value_offset, EXTENT_STORE_ALIGNMENT)
                        .saturating_add(write.payload.len() as u64),
                    EXTENT_STORE_ALIGNMENT,
                );
                if end > start
                    && physical_bytes.saturating_add(estimated)
                        > EXTENT_STORE_RECORD_BUFFER_POOL_MAX_BYTES as u64
                {
                    break;
                }
                physical_bytes = physical_bytes.saturating_add(estimated);
                end += 1;
            }
            results.extend(self.put_batch_chunk_profiled(&writes[start..end], record_stage));
            start = end;
        }
        results
    }

    fn put_batch_chunk_profiled(
        &self,
        writes: &[ExtentStoreWrite<'_>],
        record_stage: &mut dyn FnMut(&'static str, std::time::Duration),
    ) -> Vec<Result<String>> {
        let init_started = std::time::Instant::now();
        let mut results = (0..writes.len())
            .map(|_| {
                Err(StoreError::InvalidState(
                    "extent store write not submitted".to_string(),
                ))
            })
            .collect::<Vec<_>>();
        record_stage("engine_write_init", init_started.elapsed());

        let encode_packed_started = std::time::Instant::now();
        let packed_records =
            encode_packed_extent_store_records(writes, &self.buffer_pool, self.sector_writes);
        let packed_indices = packed_records
            .iter()
            .flat_map(|record| record.result_locators.iter().map(|(index, _)| *index))
            .collect::<BTreeSet<_>>();
        record_stage(
            "engine_encode_packed_records",
            encode_packed_started.elapsed(),
        );

        let encode_single_started = std::time::Instant::now();
        let single_records = writes
            .iter()
            .enumerate()
            .filter(|(index, _)| !packed_indices.contains(index))
            .map(|(index, write)| {
                (
                    index,
                    encode_extent_store_record(
                        write.logical_locator,
                        write.payload,
                        write.checksum,
                        &self.buffer_pool,
                        self.sector_writes,
                    ),
                )
            })
            .collect::<Vec<_>>();
        record_stage(
            "engine_encode_single_records",
            encode_single_started.elapsed(),
        );

        let reserve_started = std::time::Instant::now();
        let mut reserved = Vec::with_capacity(writes.len());
        let mut dead_non_active_segments = Vec::new();
        {
            let mut inner = self.inner.lock();
            for packed in packed_records {
                let index = packed.result_locators[0].0;
                let encoded = match packed.record {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        for (result_index, _) in packed.result_locators {
                            results[result_index] = Err(error.clone());
                        }
                        continue;
                    }
                };
                let mut reserve_context = ExtentStoreRecordReservationContext {
                    inner: &mut inner,
                    root: &self.root,
                    counters: &self.io_counters,
                    results: &mut results,
                    reserved: &mut reserved,
                    dead_non_active_segments: &mut dead_non_active_segments,
                    record_stage,
                    sector_writes: self.sector_writes,
                };
                reserve_encoded_extent_store_record(
                    &mut reserve_context,
                    index,
                    EncodedExtentStoreRecordReservation {
                        encoded,
                        result_locators: packed.result_locators,
                    },
                );
            }
            for (index, encoded) in single_records {
                let encoded = match encoded {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        results[index] = Err(error);
                        continue;
                    }
                };
                let mut reserve_context = ExtentStoreRecordReservationContext {
                    inner: &mut inner,
                    root: &self.root,
                    counters: &self.io_counters,
                    results: &mut results,
                    reserved: &mut reserved,
                    dead_non_active_segments: &mut dead_non_active_segments,
                    record_stage,
                    sector_writes: self.sector_writes,
                };
                reserve_encoded_extent_store_record(
                    &mut reserve_context,
                    index,
                    EncodedExtentStoreRecordReservation {
                        encoded,
                        result_locators: Vec::new(),
                    },
                );
            }
        }
        record_stage("engine_reserve_writes", reserve_started.elapsed());

        for segment_id in dead_non_active_segments {
            self.remove_dead_non_active_segment(segment_id);
        }

        let write_started = std::time::Instant::now();
        let mut reserved_writes = reserved.into_iter().collect::<Vec<_>>();
        // Safety: data writes do not need io_priority exclusion.
        // Metadata is already committed under `inner` Mutex (dropped above),
        // and the locator is not returned until after write completes, so no
        // concurrent read can reference the in-flight offset.  enter_write()
        // is only retained in rollback_uncommitted_write / delete_decoded
        // where segment file removal requires exclusive access.
        let write_results = self.write_all_batch_at(&mut reserved_writes);
        record_stage("engine_write_all_batch", write_started.elapsed());

        let merge_started = std::time::Instant::now();
        for ((index, write), write_result) in reserved_writes.into_iter().zip(write_results) {
            match write_result {
                Ok(()) => {
                    for (result_index, locator) in write.result_locators {
                        results[result_index] = Ok(locator.encode());
                    }
                }
                Err(error) => {
                    self.rollback_uncommitted_write(&write.locator);
                    results[index] = Err(error.clone());
                    for (result_index, _) in write.result_locators {
                        results[result_index] = Err(error.clone());
                    }
                }
            }
        }
        record_stage("engine_merge_write_results", merge_started.elapsed());
        results
    }

    fn contains(&self, locator: &str, expected_len: u64) -> Result<bool> {
        let locator = ExtentStoreLocator::decode(locator)?;
        if locator.value_len != expected_len {
            return Err(StoreError::InvalidState(format!(
                "extent store locator length mismatch: expected {expected_len} actual {}",
                locator.value_len
            )));
        }
        let inner = self.inner.lock();
        let Some(segment) = inner.segments.get(&locator.segment_id) else {
            return Ok(false);
        };
        validate_extent_store_locator(segment, &locator)?;
        Ok(true)
    }
    fn payload_freed(&self, locator: &str, expected_len: u64) -> Result<bool> {
        let locator = ExtentStoreLocator::decode(locator)?;
        if locator.value_len != expected_len {
            return Err(StoreError::InvalidState(format!(
                "extent store locator length mismatch: expected {expected_len} actual {}",
                locator.value_len
            )));
        }
        let inner = self.inner.lock();
        let Some(segment) = inner.segments.get(&locator.segment_id) else {
            return Ok(false);
        };
        Ok(extent_store_locator_deleted(segment, &locator))
    }
    fn get(&self, locator: &str, expected_len: u64) -> Result<Option<Vec<u8>>> {
        let locator = ExtentStoreLocator::decode(locator)?;
        if locator.value_len != expected_len {
            return Err(StoreError::InvalidState(format!(
                "extent store locator length mismatch: expected {expected_len} actual {}",
                locator.value_len
            )));
        }
        let value_len = usize::try_from(locator.value_len).map_err(|_| {
            StoreError::InvalidState(format!(
                "extent store locator length {} exceeds addressable memory",
                locator.value_len
            ))
        })?;
        let mut payload = vec![0u8; value_len];
        self.get_decoded_into(&locator, expected_len, &mut payload)?;
        Ok(Some(payload))
    }

    fn get_into(&self, locator: &str, expected_len: u64, dst: &mut [u8]) -> Result<Option<usize>> {
        let read = ExtentStoreRead {
            locator,
            expected_len,
            dst,
            allow_intermediate_buffer: false,
            allow_padded_direct_read: false,
        };
        self.get_batch_into(&mut [read])
            .into_iter()
            .next()
            .unwrap_or_else(|| {
                Err(StoreError::InvalidState(
                    "empty extent store get result".to_string(),
                ))
            })
    }

    fn get_batch_into(&self, reads: &mut [ExtentStoreRead<'_>]) -> Vec<Result<Option<usize>>> {
        self.get_batch_into_profiled(reads, &mut |_, _| {})
    }

    fn get_batch_into_profiled(
        &self,
        reads: &mut [ExtentStoreRead<'_>],
        record_stage: &mut dyn FnMut(&'static str, std::time::Duration),
    ) -> Vec<Result<Option<usize>>> {
        if reads.is_empty() {
            return Vec::new();
        }
        let decode_started = std::time::Instant::now();
        let mut decoded = reads
            .iter()
            .map(|read| ExtentStoreLocator::decode(read.locator))
            .collect::<Vec<_>>();
        record_stage("engine_decode_locators", decode_started.elapsed());

        let validate_started = std::time::Instant::now();
        let mut results = (0..reads.len())
            .map(|_| {
                Err(StoreError::InvalidState(
                    "extent store read not submitted".to_string(),
                ))
            })
            .collect::<Vec<_>>();
        let mut sortable = Vec::new();
        for index in 0..reads.len() {
            let locator = match std::mem::replace(
                &mut decoded[index],
                Err(StoreError::InvalidState(
                    "extent store read locator already consumed".to_string(),
                )),
            ) {
                Ok(locator) => locator,
                Err(error) => {
                    results[index] = Err(error);
                    continue;
                }
            };
            if locator.value_len != reads[index].expected_len {
                results[index] = Err(StoreError::InvalidState(format!(
                    "extent store locator length mismatch: expected {} actual {}",
                    reads[index].expected_len, locator.value_len
                )));
                continue;
            }
            if locator.value_len as usize > reads[index].dst.len() {
                results[index] = Err(StoreError::InvalidState(format!(
                    "extent store destination too small: need {} actual {}",
                    locator.value_len,
                    reads[index].dst.len()
                )));
                continue;
            }
            sortable.push((locator.segment_id, locator.offset, index, locator));
        }
        if sortable
            .windows(2)
            .any(|pair| pair[0].0 > pair[1].0 || pair[0].0 == pair[1].0 && pair[0].1 > pair[1].1)
        {
            sortable.sort_by_key(|(segment_id, offset, _, _)| (*segment_id, *offset));
        }
        let ordered = sortable
            .into_iter()
            .map(|(_, _, index, locator)| (index, locator))
            .collect::<Vec<_>>();
        record_stage("engine_validate_sort", validate_started.elapsed());

        let permit_started = std::time::Instant::now();
        let _permit = self.io_priority.enter_read();
        record_stage("engine_enter_read_permit", permit_started.elapsed());

        let reserve_started = std::time::Instant::now();
        let reserved_results = self.reserve_reads(&ordered);
        let mut reserved = Vec::new();
        for ((index, locator), reserve_result) in ordered.iter().copied().zip(reserved_results) {
            let (file, direct_file, packed, live_packed) = match reserve_result {
                Ok(files) => files,
                Err(error) => {
                    results[index] = Err(error);
                    continue;
                }
            };
            reserved.push((index, locator, file, direct_file, packed, live_packed));
        }
        record_stage("engine_reserve_reads", reserve_started.elapsed());

        let disjoint_started = std::time::Instant::now();
        let read_results = self.with_disjoint_read_buffers(reads, reserved, |reserved_reads| {
            record_stage("engine_build_reserved_reads", disjoint_started.elapsed());
            let read_started = std::time::Instant::now();
            let results = self.read_batch_with_packed_blocks_at(reserved_reads, record_stage);
            record_stage(
                "engine_read_batch_with_packed_blocks",
                read_started.elapsed(),
            );
            results
        });
        let fill_started = std::time::Instant::now();
        for ((index, locator), read_result) in read_results {
            match read_result {
                Ok(()) => results[index] = Ok(Some(locator.value_len as usize)),
                Err(error) => results[index] = Err(error),
            }
        }
        record_stage("engine_fill_results", fill_started.elapsed());
        results
    }

    fn get_pinned(&self, locator: &str, expected_len: u64) -> Result<Option<ColdObjectPayload>> {
        let mut results = self.get_pinned_batch(&[(locator, expected_len)]);
        results.pop().unwrap_or_else(|| {
            Err(StoreError::InvalidState(
                "empty extent store pinned get result".to_string(),
            ))
        })
    }

    fn get_pinned_batch(&self, reads: &[(&str, u64)]) -> Vec<Result<Option<ColdObjectPayload>>> {
        if reads.is_empty() {
            return Vec::new();
        }
        let mut results = (0..reads.len())
            .map(|_| {
                Err(StoreError::InvalidState(
                    "extent store pinned read not submitted".to_string(),
                ))
            })
            .collect::<Vec<_>>();
        let policy = self.pinned_read_policy;
        let mut locators = Vec::with_capacity(reads.len());
        for (index, (locator, expected_len)) in reads.iter().copied().enumerate() {
            if !policy.enabled {
                self.io_counters
                    .record_pinned_fallback(ExtentStorePinnedFallbackReason::Disabled);
                continue;
            }
            if expected_len < policy.min_value_bytes as u64 {
                self.io_counters
                    .record_pinned_fallback(ExtentStorePinnedFallbackReason::BelowMinValue);
                continue;
            }
            match ExtentStoreLocator::decode(locator) {
                Ok(locator) if locator.value_len == expected_len => locators.push((index, locator)),
                Ok(locator) => {
                    results[index] = Err(StoreError::InvalidState(format!(
                        "extent store locator length mismatch: expected {expected_len} actual {}",
                        locator.value_len
                    )));
                }
                Err(error) => results[index] = Err(error),
            }
        }
        let _permit = self.io_priority.enter_read();
        let mut reserved = Vec::with_capacity(locators.len());
        {
            let inner = self.inner.lock();
            for (index, locator) in locators {
                let segment = match inner.segments.get(&locator.segment_id) {
                    Some(segment) => segment,
                    None => {
                        results[index] = Err(StoreError::NotFound(format!(
                            "extent store segment {} is not open",
                            locator.segment_id
                        )));
                        continue;
                    }
                };
                if segment
                    .corrupt_records
                    .contains(&(locator.offset, locator.record_len))
                {
                    results[index] = Err(discarded_extent_store_record_error(locator.segment_id));
                    continue;
                }
                if extent_store_locator_deleted(segment, &locator) {
                    results[index] = Err(StoreError::NotFound(format!(
                        "extent store locator in segment {} was deleted",
                        locator.segment_id
                    )));
                    continue;
                }
                let segment_len = segment.live_bytes.saturating_add(segment.dead_bytes) as usize;
                let packed = segment
                    .packed_blocks
                    .contains_key(&(locator.offset, locator.record_len));
                reserved.push(ReservedExtentStorePinnedRead {
                    index,
                    locator,
                    file: segment.file.clone(),
                    segment_len,
                    packed,
                });
            }
        }
        let prefetch_mode = pinned_prefetch_mode();
        if matches!(
            prefetch_mode,
            ExtentStorePinnedPrefetchMode::Fadvise | ExtentStorePinnedPrefetchMode::Readahead
        ) {
            prefetch_pinned_read_files(&reserved, prefetch_mode);
        }
        let mut mappings = BTreeMap::<u64, Result<std::sync::Arc<ExtentStoreMmap>>>::new();
        for read in reserved {
            let mapping = match mappings.entry(read.locator.segment_id) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.get().clone(),
                std::collections::btree_map::Entry::Vacant(entry) => entry
                    .insert(self.mmap_segment(
                        read.locator.segment_id,
                        read.file.clone(),
                        read.segment_len,
                        policy,
                    ))
                    .clone(),
            };
            results[read.index] = mapping.and_then(|mapping| {
                if matches!(
                    prefetch_mode,
                    ExtentStorePinnedPrefetchMode::Madvise | ExtentStorePinnedPrefetchMode::Touch
                ) {
                    prefetch_pinned_read_mapping(&mapping, &read, prefetch_mode)?;
                }
                self.pinned_payload_from_mapping(mapping, &read)
            });
        }
        results
    }

    fn pinned_payload_from_mapping(
        &self,
        mapping: std::sync::Arc<ExtentStoreMmap>,
        read: &ReservedExtentStorePinnedRead,
    ) -> Result<Option<ColdObjectPayload>> {
        let record_start = read.locator.offset as usize;
        let record_len = read.locator.record_len as usize;
        let record = mapping.slice(record_start, record_len)?;
        validate_pinned_record(&read.locator, record, read.packed)?;
        let value_offset = record_start
            .checked_add(read.locator.value_offset as usize)
            .ok_or_else(|| {
                StoreError::InvalidState("extent store pinned value offset overflow".to_string())
            })?;
        let value_len = read.locator.value_len as usize;
        self.io_counters.record_pinned_payload_create(value_len);
        self.io_counters.record_pinned_read(value_len);
        let payload = ColdPayloadRef::new(std::sync::Arc::new(ExtentStoreMmapPayloadRef {
            mapping,
            counters: self.io_counters.clone(),
            offset: value_offset,
            len: value_len,
        }));
        Ok(Some(ColdObjectPayload::Borrowed(payload)))
    }

    fn mmap_segment(
        &self,
        segment_id: u64,
        file: Arc<ExtentStoreFile>,
        len: usize,
        policy: ExtentStorePinnedReadPolicy,
    ) -> Result<std::sync::Arc<ExtentStoreMmap>> {
        {
            let mappings = self.mmap_cache.mappings.lock();
            if let Some(mapping) = mappings.get(&segment_id) {
                if mapping.len >= len {
                    self.io_counters.record_mmap_cache_hit();
                    return Ok(mapping.clone());
                }
                self.io_counters
                    .record_pinned_fallback(ExtentStorePinnedFallbackReason::MappingTooShort);
            }
        }
        self.io_counters.record_mmap_cache_miss();
        let active_refs = self.io_counters.pinned_payload_active_refs();
        let active_bytes = self.io_counters.pinned_payload_active_bytes();
        if active_refs >= policy.max_active_refs
            || active_bytes.saturating_add(len as u64) > policy.max_active_bytes
        {
            self.io_counters
                .record_pinned_fallback(ExtentStorePinnedFallbackReason::QuotaExceeded);
            return Err(StoreError::QuotaExceeded {
                kind: mooncake_store_core::error::QuotaKind::Bytes,
                message: "extent store pinned payload quota exceeded".to_string(),
            });
        }
        {
            let mappings = self.mmap_cache.mappings.lock();
            let current_bytes = mappings
                .values()
                .map(|mapping| mapping.len as u64)
                .sum::<u64>();
            let existing_len = mappings
                .get(&segment_id)
                .map(|mapping| mapping.len as u64)
                .unwrap_or(0);
            let new_bytes = current_bytes
                .saturating_sub(existing_len)
                .saturating_add(len as u64);
            if (existing_len == 0 && mappings.len() >= policy.max_mmap_segments)
                || new_bytes > policy.max_mmap_bytes
            {
                self.io_counters
                    .record_pinned_fallback(ExtentStorePinnedFallbackReason::QuotaExceeded);
                return Err(StoreError::QuotaExceeded {
                    kind: mooncake_store_core::error::QuotaKind::Bytes,
                    message: "extent store mmap cache quota exceeded".to_string(),
                });
            }
        }
        let mapping = match ExtentStoreMmap::map(file, len) {
            Ok(mapping) => {
                self.io_counters.record_mmap_create(true);
                std::sync::Arc::new(mapping)
            }
            Err(error) => {
                self.io_counters.record_mmap_create(false);
                self.io_counters
                    .record_pinned_fallback(ExtentStorePinnedFallbackReason::MmapFailed);
                return Err(error);
            }
        };
        let (segments, bytes) = {
            let mut mappings = self.mmap_cache.mappings.lock();
            mappings.insert(segment_id, mapping.clone());
            let bytes = mappings
                .values()
                .map(|mapping| mapping.len as u64)
                .sum::<u64>();
            (mappings.len(), bytes)
        };
        self.io_counters.record_mmap_cache_state(segments, bytes);
        Ok(mapping)
    }

    fn get_decoded_into(
        &self,
        locator: &ExtentStoreLocator,
        expected_len: u64,
        dst: &mut [u8],
    ) -> Result<()> {
        if locator.value_len != expected_len {
            return Err(StoreError::InvalidState(format!(
                "extent store locator length mismatch: expected {expected_len} actual {}",
                locator.value_len
            )));
        }
        if locator.value_len as usize > dst.len() {
            return Err(StoreError::InvalidState(format!(
                "extent store destination too small: need {} actual {}",
                locator.value_len,
                dst.len()
            )));
        }
        let _permit = self.io_priority.enter_read();
        let (file, direct_file) = {
            let inner = self.inner.lock();
            let segment = inner.segments.get(&locator.segment_id).ok_or_else(|| {
                StoreError::NotFound(format!(
                    "extent store segment {} is not open",
                    locator.segment_id
                ))
            })?;
            validate_extent_store_locator(segment, locator)?;
            (segment.file.clone(), segment.direct_file.clone())
        };
        let value_len = locator.value_len as usize;
        let direct_len = direct_file
            .as_ref()
            .and_then(|_| direct_read_len(locator, dst, false));
        let (file, fixed_file_key, read_len) = match (direct_file.as_ref(), direct_len) {
            (Some(file), Some(direct_len)) => (
                file,
                ExtentStoreFixedFileKey::for_direct(locator.segment_id),
                direct_len,
            ),
            _ => (
                &file,
                ExtentStoreFixedFileKey::for_buffered(locator.segment_id),
                value_len,
            ),
        };
        self.read_exact_at(
            file,
            fixed_file_key,
            locator.offset + locator.value_offset,
            &mut dst[..read_len],
        )?;
        Ok(())
    }

    fn reserve_reads(
        &self,
        reads: &[(usize, ExtentStoreLocator)],
    ) -> Vec<Result<ExtentStoreReadFiles>> {
        let inner = self.inner.lock();
        let mut files =
            BTreeMap::<u64, Result<(Arc<ExtentStoreFile>, Option<Arc<ExtentStoreFile>>)>>::new();
        reads
            .iter()
            .map(|(_, locator)| -> Result<ExtentStoreReadFiles> {
                let segment = inner.segments.get(&locator.segment_id).ok_or_else(|| {
                    StoreError::NotFound(format!(
                        "extent store segment {} is not open",
                        locator.segment_id
                    ))
                })?;
                validate_extent_store_locator(segment, locator)?;
                let files_for_segment = files
                    .entry(locator.segment_id)
                    .or_insert_with(|| Ok((segment.file.clone(), segment.direct_file.clone())))
                    .clone()?;
                let packed_state = segment
                    .packed_blocks
                    .get(&(locator.offset, locator.record_len));
                let packed = packed_state.is_some();
                let live_packed = packed_state.is_some_and(|state| {
                    state.live_count > 0 && state.live_count <= state.entry_count
                });
                Ok((
                    files_for_segment.0,
                    files_for_segment.1,
                    packed,
                    live_packed,
                ))
            })
            .collect()
    }

    fn with_disjoint_read_buffers(
        &self,
        reads: &mut [ExtentStoreRead<'_>],
        reserved: Vec<ReservedExtentStoreReadWithFiles>,
        f: impl FnOnce(&mut [(usize, ReservedExtentStoreRead<'_>)]) -> Vec<Result<()>>,
    ) -> Vec<((usize, ExtentStoreLocator), Result<()>)> {
        let allow_intermediate_buffers = reads
            .iter()
            .map(|read| read.allow_intermediate_buffer)
            .collect::<Vec<_>>();
        let allow_padded_direct_reads = reads
            .iter()
            .map(|read| read.allow_padded_direct_read)
            .collect::<Vec<_>>();
        let mut slots = reads
            .iter_mut()
            .map(|read| Some(&mut *read.dst))
            .collect::<Vec<_>>();
        let mut reserved_reads = reserved
            .into_iter()
            .map(|(index, locator, file, direct_file, packed, live_packed)| {
                let dst = slots[index]
                    .take()
                    .expect("each extent store batch read index should be unique");
                (
                    index,
                    ReservedExtentStoreRead {
                        locator,
                        file,
                        direct_file,
                        dst,
                        allow_intermediate_buffer: allow_intermediate_buffers[index],
                        allow_padded_direct_read: allow_padded_direct_reads[index] && !packed,
                        is_live_packed_block: live_packed,
                    },
                )
            })
            .collect::<Vec<_>>();
        let read_results = f(&mut reserved_reads);
        reserved_reads
            .into_iter()
            .zip(read_results)
            .map(|((index, read), result)| ((index, read.locator), result))
            .collect()
    }

    fn delete(&self, locator: &str) -> Result<bool> {
        let locator = match ExtentStoreLocator::decode(locator) {
            Ok(locator) => locator,
            Err(_) => return Ok(false),
        };
        self.delete_decoded(&locator)
    }

    fn rollback_uncommitted_write(&self, locator: &ExtentStoreLocator) {
        let _permit = self.io_priority.enter_write();
        let mut removed_segment = None;
        {
            let mut inner = self.inner.lock();
            let active_segment_id = inner.active_segment_id;
            let delete_result = {
                let Some(segment) = inner.segments.get_mut(&locator.segment_id) else {
                    return;
                };
                let Some(delete_result) = apply_delete_to_segment(segment, locator) else {
                    return;
                };
                if segment.live_bytes == 0 && locator.segment_id != active_segment_id {
                    removed_segment = inner.segments.remove(&locator.segment_id);
                }
                delete_result
            };
            if removed_segment.is_some() {
                inner.free_extents.remove_segment(locator.segment_id);
            } else if let Some((offset, len)) = delete_result.free_extent {
                inner
                    .free_extents
                    .insert_exact(locator.segment_id, offset, len);
            }
        }
        if let Some(segment) = removed_segment {
            let _ = self.remove_segment_file(locator.segment_id, segment);
        }
    }

    fn remove_dead_non_active_segment(&self, segment_id: u64) {
        let _permit = self.io_priority.enter_write();
        let removed_segment = {
            let mut inner = self.inner.lock();
            if segment_id == inner.active_segment_id {
                return;
            }
            let Some(segment) = inner.segments.get(&segment_id) else {
                return;
            };
            if segment.live_bytes != 0 {
                return;
            }
            inner.segments.remove(&segment_id)
        };
        if let Some(segment) = removed_segment {
            if let Err(error) = self.remove_segment_file(segment_id, segment) {
                warn!(
                    segment_id,
                    error = %error,
                    "failed to remove dead extent store segment after rollover"
                );
            }
        }
    }

    /// Reclaims payload that no route references any more.
    ///
    /// One pass freezes up to max_segments sealed segments whose last write is
    /// older than not_written_after, enumerates their records, and deletes
    /// every record block (or packed entry) the live index does not pin. Each
    /// deletion is journaled before it is applied, so a crash mid-sweep replays
    /// cleanly at startup.
    ///
    /// Safety: a frozen segment takes no new allocations, so the block layout
    /// cannot change under the scan. A segment whose file was modified after it
    /// was selected is abandoned before anything is deleted. Segments are only
    /// unlinked once their live reference count reaches zero.
    fn orphan_sweep(
        &self,
        live: &ExtentStoreLiveIndex,
        max_segments: usize,
        not_written_after: std::time::SystemTime,
    ) -> ExtentStoreOrphanSweepStats {
        let mut stats = ExtentStoreOrphanSweepStats::default();
        for segment_id in self.reserve_orphan_sweep_segments(max_segments, not_written_after) {
            stats.scanned_segments = stats.scanned_segments.saturating_add(1);
            match self.sweep_orphan_segment(segment_id, live, not_written_after, &mut stats) {
                Ok(true) => {}
                Ok(false) => {
                    stats.skipped_segments = stats.skipped_segments.saturating_add(1);
                }
                Err(error) => {
                    stats.skipped_segments = stats.skipped_segments.saturating_add(1);
                    warn!(
                        segment_id,
                        error = %error,
                        "extent store orphan sweep skipped a segment"
                    );
                }
            }
            self.release_orphan_sweep_segment(segment_id);
        }
        stats
    }

    /// Freezes up to max_segments sweepable segments and returns them.
    ///
    /// Only sealed segments qualify: the active segment is still appended to.
    /// A segment is eligible when it still holds payload and neither wrote nor
    /// handed out an extent since the grace cutoff. Freezing it then keeps new
    /// allocations out for the duration of the scan.
    fn reserve_orphan_sweep_segments(
        &self,
        max_segments: usize,
        not_written_after: std::time::SystemTime,
    ) -> Vec<u64> {
        let max_segments = max_segments.max(1);
        let mut inner = self.inner.lock();
        let active_segment_id = inner.active_segment_id;
        let cursor = inner.orphan_sweep_cursor;
        let candidates: Vec<u64> = inner
            .segments
            .keys()
            .copied()
            .filter(|segment_id| {
                *segment_id != active_segment_id
                    && !inner.sweeping_segments.contains(segment_id)
                    && inner
                        .segments
                        .get(segment_id)
                        .is_some_and(|segment| segment.live_bytes > 0)
            })
            .collect();
        let start = candidates.partition_point(|segment_id| *segment_id < cursor);
        let mut selected = Vec::new();
        for segment_id in candidates[start..].iter().chain(candidates[..start].iter()) {
            let eligible = inner.segments.get(segment_id).is_some_and(|segment| {
                segment.last_allocated_at <= not_written_after
                    && segment
                        .file
                        .metadata()
                        .ok()
                        .and_then(|metadata| metadata.modified().ok())
                        .is_some_and(|modified| modified <= not_written_after)
            });
            if !eligible {
                continue;
            }
            selected.push(*segment_id);
            if selected.len() >= max_segments {
                break;
            }
        }
        for segment_id in &selected {
            inner.sweeping_segments.insert(*segment_id);
        }
        inner.orphan_sweep_cursor = selected.last().map(|id| id.saturating_add(1)).unwrap_or(0);
        selected
    }

    fn release_orphan_sweep_segment(&self, segment_id: u64) {
        let mut inner = self.inner.lock();
        inner.sweeping_segments.remove(&segment_id);
    }

    /// Scans one frozen segment and reclaims its unreferenced payload.
    ///
    /// Returns Ok(false) when the segment changed after it was frozen: its
    /// extents may already be reused, so nothing from this scan is safe.
    fn sweep_orphan_segment(
        &self,
        segment_id: u64,
        live: &ExtentStoreLiveIndex,
        not_written_after: std::time::SystemTime,
        stats: &mut ExtentStoreOrphanSweepStats,
    ) -> Result<bool> {
        let (file, scan_len) = {
            let inner = self.inner.lock();
            let Some(segment) = inner.segments.get(&segment_id) else {
                return Ok(false);
            };
            (segment.file.clone(), segment.allocated_len)
        };
        let mut candidates = Vec::new();
        let mut deferred_records = 0u64;
        scan_extent_store_headers(
            0,
            scan_len,
            Some(EXTENT_STORE_ALIGNMENT),
            |offset| {
                let mut header = [0u8; EXTENT_STORE_HEADER_LEN];
                let read = file.read_at(&mut header, offset).map_err(|error| {
                    StoreError::Transport(format!(
                        "failed to read extent store segment {segment_id} header at {offset}: {error}"
                    ))
                })?;
                if read == 0 || header.iter().all(|byte| *byte == 0) {
                    return Ok(None);
                }
                if read != EXTENT_STORE_HEADER_LEN {
                    return Err(StoreError::InvalidState(format!(
                        "extent store segment {segment_id} has a partial header at offset {offset}"
                    )));
                }
                Ok(Some(header))
            },
            |offset, header| {
                stats.scanned_records = stats.scanned_records.saturating_add(1);
                let block = (offset, header.record_len);
                let live_values = live.block(segment_id, block);
                if header.record_kind == EXTENT_STORE_RECORD_KIND_PACKED && header.key_len > 0 {
                    Self::collect_packed_orphans(
                        &file,
                        segment_id,
                        offset,
                        header,
                        live_values,
                        &mut candidates,
                        &mut deferred_records,
                    )?;
                } else if live_values.is_none() {
                    candidates.push(ExtentStoreLocator {
                        segment_id,
                        offset,
                        record_len: header.record_len,
                        value_offset: header.value_offset,
                        value_len: header.value_len,
                        generation: 0,
                    });
                }
                Ok(())
            },
        )?;
        stats.deferred_records = stats.deferred_records.saturating_add(deferred_records);
        if candidates.is_empty() {
            return Ok(true);
        }
        if !self.segment_unchanged_since(segment_id, not_written_after) {
            return Ok(false);
        }
        self.apply_orphan_candidates(segment_id, &candidates, stats)?;
        Ok(true)
    }

    /// Enumerates the entries of one packed block and queues the ones no route
    /// pins. A referenced block whose on-disk index matches none of the route
    /// offsets is left alone until metadata settles; deleting it would strand
    /// the routes that still point into it.
    fn collect_packed_orphans(
        file: &ExtentStoreFile,
        segment_id: u64,
        offset: u64,
        header: ExtentStoreRecordHeader,
        live_values: Option<&BTreeSet<u64>>,
        candidates: &mut Vec<ExtentStoreLocator>,
        deferred_records: &mut u64,
    ) -> Result<()> {
        let entry_count = usize::try_from(header.key_len).map_err(|_| {
            StoreError::InvalidState("extent store packed entry count overflows usize".to_string())
        })?;
        let index_start = offset
            .checked_add(EXTENT_STORE_HEADER_LEN as u64)
            .ok_or_else(|| {
                StoreError::InvalidState("extent store packed index offset overflow".to_string())
            })?;
        let index_len = (entry_count as u64)
            .checked_mul(EXTENT_STORE_PACKED_ENTRY_INDEX_LEN)
            .ok_or_else(|| {
                StoreError::InvalidState("extent store packed index length overflow".to_string())
            })?;
        if index_start.saturating_add(index_len) > offset.saturating_add(header.record_len) {
            return Err(StoreError::InvalidState(format!(
                "extent store packed block at {offset} has an index outside its record"
            )));
        }
        let mut index = vec![0u8; index_len as usize];
        file.read_exact_at(&mut index, index_start).map_err(|error| {
            StoreError::Transport(format!(
                "failed to read extent store segment {segment_id} packed index at {index_start}: {error}"
            ))
        })?;
        let mut matched_live = false;
        for entry_index in 0..entry_count {
            let entry_start = entry_index * EXTENT_STORE_PACKED_ENTRY_INDEX_LEN as usize;
            let relative_offset = u64::from_le_bytes(
                index[entry_start..entry_start + 8]
                    .try_into()
                    .expect("packed entry offset slice length"),
            );
            let value_len = u64::from_le_bytes(
                index[entry_start + 8..entry_start + 16]
                    .try_into()
                    .expect("packed entry length slice length"),
            );
            let value_offset = header
                .value_offset
                .checked_add(relative_offset)
                .ok_or_else(|| {
                    StoreError::InvalidState(
                        "extent store packed entry offset overflow".to_string(),
                    )
                })?;
            if live_values.is_some_and(|values| values.contains(&value_offset)) {
                matched_live = true;
                continue;
            }
            candidates.push(ExtentStoreLocator {
                segment_id,
                offset,
                record_len: header.record_len,
                value_offset,
                value_len,
                generation: 0,
            });
        }
        if live_values.is_some() && !matched_live {
            *deferred_records = deferred_records.saturating_add(entry_count as u64);
            candidates.truncate(candidates.len() - entry_count);
        }
        Ok(())
    }

    fn segment_unchanged_since(
        &self,
        segment_id: u64,
        not_written_after: std::time::SystemTime,
    ) -> bool {
        let inner = self.inner.lock();
        inner.segments.get(&segment_id).is_some_and(|segment| {
            segment.last_allocated_at <= not_written_after
                && segment
                    .file
                    .metadata()
                    .ok()
                    .and_then(|metadata| metadata.modified().ok())
                    .is_some_and(|modified| modified <= not_written_after)
        })
    }

    fn apply_orphan_candidates(
        &self,
        segment_id: u64,
        candidates: &[ExtentStoreLocator],
        stats: &mut ExtentStoreOrphanSweepStats,
    ) -> Result<()> {
        let resolved = {
            let inner = self.inner.lock();
            let Some(segment) = inner.segments.get(&segment_id) else {
                return Ok(());
            };
            let mut resolved = Vec::new();
            for candidate in candidates {
                // The scan cannot see the allocation generation. Resolve it
                // before the journal so a later delete of the same allocation
                // dedups, and skip a candidate that cannot be resolved.
                let Some(generation) = allocation_generation_for_sweep(segment, candidate) else {
                    continue;
                };
                let mut candidate = *candidate;
                candidate.generation = generation;
                if extent_store_locator_deleted(segment, &candidate) {
                    continue;
                }
                resolved.push(candidate);
            }
            resolved
        };
        if resolved.is_empty() {
            return Ok(());
        }
        let journal = { self.inner.lock().delete_journal.clone() };
        for candidate in &resolved {
            append_delete_journal_record(&journal, candidate)?;
        }

        let _permit = self.io_priority.enter_write();
        let mut freed_extents = Vec::new();
        let mut removed_segment = None;
        {
            let mut inner = self.inner.lock();
            let active_segment_id = inner.active_segment_id;
            let Some(segment) = inner.segments.get_mut(&segment_id) else {
                return Ok(());
            };
            for candidate in &resolved {
                if extent_store_locator_deleted(segment, candidate) {
                    continue;
                }
                let in_bounds = candidate
                    .offset
                    .checked_add(candidate.record_len)
                    .is_some_and(|end| end <= segment.allocated_len);
                if !in_bounds {
                    continue;
                }
                let Some(delete_result) = apply_delete_to_segment(segment, candidate) else {
                    continue;
                };
                stats.reclaimed_records = stats.reclaimed_records.saturating_add(1);
                let reclaimed_bytes = delete_result
                    .free_extent
                    .map_or(candidate.value_len, |(_, len)| len);
                stats.reclaimed_bytes = stats.reclaimed_bytes.saturating_add(reclaimed_bytes);
                if let Some((offset, len)) = delete_result.free_extent {
                    freed_extents.push((offset, len));
                }
            }
            let fully_dead = inner
                .segments
                .get(&segment_id)
                .is_some_and(|segment| segment.live_bytes == 0 && segment_id != active_segment_id);
            if fully_dead {
                removed_segment = inner.segments.remove(&segment_id);
                inner.free_extents.remove_segment(segment_id);
            } else {
                for (offset, len) in freed_extents {
                    inner.free_extents.insert_exact(segment_id, offset, len);
                }
            }
        }
        if let Some(segment) = removed_segment {
            self.remove_segment_file(segment_id, segment)?;
            stats.unlinked_segments = stats.unlinked_segments.saturating_add(1);
        }
        Ok(())
    }

    fn delete_decoded(&self, locator: &ExtentStoreLocator) -> Result<bool> {
        let pending_key = (locator.segment_id, locator.offset, locator.record_len);
        let (journal, next_generation) = {
            let mut inner = self.inner.lock();
            let Some(segment) = inner.segments.get(&locator.segment_id) else {
                return Ok(false);
            };
            if extent_store_locator_deleted(segment, locator) {
                return Ok(false);
            }
            if !extent_store_locator_within_segment(segment, locator)? {
                return Ok(false);
            }
            let next_generation = next_extent_store_generation_after(locator.generation)?;
            let pending = inner.pending_deletes.entry(pending_key).or_default();
            pending.waiters = pending.waiters.checked_add(1).ok_or_else(|| {
                StoreError::InvalidState("extent store pending delete overflow".to_string())
            })?;
            (inner.delete_journal.clone(), next_generation)
        };
        // Commit outside the engine lock so concurrent deletes can share a
        // journal write. The extent remains allocated until the journal is
        // durable, so a failed commit cannot make the object disappear.
        let journal_result = append_delete_journal_record(&journal, locator);

        let _permit = self.io_priority.enter_write();
        let mut apply_error = None;
        let (applied, removed_segment) = {
            let mut inner = self.inner.lock();
            let (applied_now, freed_extent) = if journal_result.is_ok() {
                match apply_committed_delete_locked(&mut inner, locator, next_generation) {
                    Ok(result) => result,
                    Err(error) => {
                        apply_error = Some(error);
                        (false, false)
                    }
                }
            } else {
                (false, false)
            };
            let removed_segment =
                complete_pending_delete_locked(&mut inner, pending_key, freed_extent);
            (applied_now, removed_segment)
        };
        if let Some((segment_id, segment)) = removed_segment {
            self.remove_segment_file(segment_id, segment)?;
        }
        if let Some(error) = apply_error {
            return Err(error);
        }
        journal_result?;
        Ok(applied)
    }

    fn is_extent_store_locator(value: &str) -> bool {
        value.starts_with(EXTENT_STORE_LOCATOR_PREFIX)
            && value.as_bytes().get(EXTENT_STORE_LOCATOR_PREFIX.len()) == Some(&b':')
    }

    fn remove_segment_file(&self, segment_id: u64, segment: ExtentStoreSegment) -> Result<()> {
        if let ExtentStoreIo::WorkerPair(pair) = &self.io {
            pair.read_worker.unregister_segment_files(segment_id)?;
            pair.write_worker.unregister_segment_files(segment_id)?;
        }
        let (segments, bytes) = {
            let mut mappings = self.mmap_cache.mappings.lock();
            mappings.remove(&segment_id);
            let bytes = mappings
                .values()
                .map(|mapping| mapping.len as u64)
                .sum::<u64>();
            (mappings.len(), bytes)
        };
        self.io_counters.record_mmap_cache_state(segments, bytes);
        let path = segment.path.clone();
        drop(segment);
        remove_extent_store_segment_file(&path)?;
        Ok(())
    }

    fn read_exact_at(
        &self,
        file: &ExtentStoreFile,
        fixed_file_key: ExtentStoreFixedFileKey,
        mut offset: u64,
        mut payload: &mut [u8],
    ) -> Result<()> {
        while !payload.is_empty() {
            let read = self.submit_read(file, fixed_file_key, offset, payload)?;
            if read == 0 {
                return Err(StoreError::NotFound(
                    "extent store read reached EOF".to_string(),
                ));
            }
            offset = offset.saturating_add(read as u64);
            let (_, rest) = payload.split_at_mut(read);
            payload = rest;
        }
        Ok(())
    }

    fn write_all_batch_at(
        &self,
        writes: &mut [(usize, ReservedExtentStoreWrite<'_>)],
    ) -> Vec<Result<()>> {
        match &self.io {
            ExtentStoreIo::WorkerPair(pair) => {
                // The worker owns both direct and buffered Writev submissions.
                // Keep borrowed iovecs on the async path so unaligned records
                // avoid payload staging without sacrificing queue depth or
                // worker backpressure.
                submit_write_batch_io_worker(&pair.write_worker, writes)
            }
            ExtentStoreIo::Blocking(lock) => {
                let _blocking = lock.lock();
                let mut scratch = match ExtentStoreScratchWorkspace::new(&self.io_counters) {
                    Ok(scratch) => scratch,
                    Err(error) => {
                        return writes
                            .iter()
                            .map(|_| Err(StoreError::Transport(format!("{error}"))))
                            .collect();
                    }
                };
                writes
                    .iter()
                    .map(|(_, write)| match write_lane(write) {
                        ExtentStoreWriteLane::Direct => {
                            self.io_counters
                                .direct_write_ops
                                .fetch_add(1, AtomicOrdering::Relaxed);
                            let file = write
                                .direct_file
                                .as_ref()
                                .expect("direct write lane requires direct file");
                            write_vectored_all_direct_at_blocking(
                                file,
                                write.locator.offset,
                                &write.record,
                            )
                        }
                        ExtentStoreWriteLane::Buffered => {
                            self.io_counters
                                .buffered_write_ops
                                .fetch_add(1, AtomicOrdering::Relaxed);
                            write_vectored_all_at_blocking(
                                &write.file,
                                write.locator.offset,
                                &write.record,
                            )
                        }
                        ExtentStoreWriteLane::DirectScratch => {
                            let file = write
                                .direct_file
                                .as_ref()
                                .expect("direct scratch lane requires direct file");
                            self.io_counters
                                .direct_scratch_write_ops
                                .fetch_add(1, AtomicOrdering::Relaxed);
                            write_direct_record_blocking(
                                file,
                                write.locator.offset,
                                &write.record,
                                &mut scratch,
                            )
                        }
                    })
                    .collect()
            }
        }
    }

    fn read_batch_with_packed_blocks_at(
        &self,
        reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
        record_stage: &mut dyn FnMut(&'static str, std::time::Duration),
    ) -> Vec<Result<()>> {
        let packed_group_started = std::time::Instant::now();
        let packed_blocks = reads
            .iter()
            .enumerate()
            .filter(|(_, (_, read))| {
                let value_len = read.locator.value_len as usize;
                read.allow_intermediate_buffer
                    && read.locator.value_len <= EXTENT_STORE_PACKED_BLOCK_READ_MAX_ENTRY_BYTES
                    && direct_read_len(&read.locator, read.dst, read.allow_padded_direct_read)
                        .is_none()
                    && value_len <= read.dst.len()
            })
            .fold(
                BTreeMap::<(u64, u64, u64), Vec<PackedExtentStoreReadEntry>>::new(),
                |mut blocks, (index, (_, read))| {
                    blocks.entry(read.locator.block_key()).or_default().push(
                        PackedExtentStoreReadEntry {
                            index,
                            value_offset: read.locator.value_offset,
                        },
                    );
                    blocks
                },
            )
            .into_iter()
            .filter(|(_, entries)| entries.len() > 1)
            .map(|(block, mut entries)| {
                entries.sort_by_key(|entry| entry.value_offset);
                let indices = entries
                    .into_iter()
                    .map(|entry| entry.index)
                    .collect::<Vec<_>>();
                (block, indices)
            })
            .collect::<Vec<_>>();
        record_stage(
            "engine_read_build_packed_groups",
            packed_group_started.elapsed(),
        );
        if packed_blocks.is_empty() {
            let fallback_started = std::time::Instant::now();
            let results = self.read_batch_at(reads);
            record_stage("engine_read_fallback_values", fallback_started.elapsed());
            return results;
        }
        let span_read_limit = packed_span_max_read_bytes(reads, &packed_blocks);
        let mut completed = vec![false; reads.len()];
        let mut results = (0..reads.len()).map(|_| Ok(())).collect::<Vec<_>>();
        let packed_read_started = std::time::Instant::now();
        self.read_packed_block_spans(
            reads,
            packed_blocks,
            span_read_limit,
            &mut completed,
            &mut results,
        );
        record_stage("engine_read_packed_blocks", packed_read_started.elapsed());
        let fallback_started = std::time::Instant::now();
        if completed.iter().any(|done| !done) {
            let fallback_results = self.read_batch_at_with_completed(reads, &completed);
            for (index, fallback_result) in fallback_results.into_iter().enumerate() {
                if !completed[index] {
                    results[index] = fallback_result;
                }
            }
        }
        record_stage("engine_read_fallback_values", fallback_started.elapsed());
        results
    }

    fn read_packed_block_spans(
        &self,
        reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
        packed_blocks: Vec<((u64, u64, u64), Vec<usize>)>,
        span_read_limit: u64,
        completed: &mut [bool],
        results: &mut [Result<()>],
    ) {
        let mut blocks = packed_blocks
            .into_iter()
            .filter_map(|((segment_id, offset, record_len), indices)| {
                if !reads[indices[0]].1.is_live_packed_block {
                    return None;
                }
                let packed_entry_count =
                    packed_block_entry_count(reads, &indices).unwrap_or(indices.len());
                Some(PackedExtentStoreReadBlock {
                    segment_id,
                    offset,
                    record_len,
                    indices,
                    packed_entry_count,
                })
            })
            .collect::<Vec<_>>();
        blocks.sort_by_key(|block| (block.segment_id, block.offset));
        let mut units = Vec::new();
        let mut block_iter = blocks.into_iter().peekable();
        while let Some(first_block) = block_iter.next() {
            let segment_id = first_block.segment_id;
            let span_start = first_block.offset;
            let mut span_end = first_block.offset + first_block.record_len;
            let mut requested_bytes = first_block.record_len;
            let mut span_blocks = vec![first_block];
            while let Some(next) = block_iter.peek() {
                if next.segment_id != segment_id {
                    break;
                }
                let gap = next.offset.saturating_sub(span_end);
                let next_span_end = span_end.max(next.offset + next.record_len);
                let next_span_len = next_span_end - span_start;
                let next_requested = requested_bytes.saturating_add(next.record_len);
                if gap > EXTENT_STORE_PACKED_SPAN_MAX_GAP
                    || next_span_len > span_read_limit
                    || next_span_len
                        > next_requested
                            .saturating_mul(EXTENT_STORE_PACKED_SPAN_MAX_READ_AMPLIFICATION_NUM)
                {
                    break;
                }
                span_end = next_span_end;
                requested_bytes = next_requested;
                span_blocks.push(block_iter.next().expect("peeked packed block should exist"));
            }
            if span_blocks.len() >= EXTENT_STORE_PACKED_SPAN_MIN_BLOCKS {
                units.push(PackedExtentStoreReadUnit::Span {
                    blocks: span_blocks,
                    span_start,
                    span_end,
                });
            } else {
                units.push(PackedExtentStoreReadUnit::SingleBlock(
                    span_blocks
                        .pop()
                        .expect("single packed block group should not be empty"),
                ));
            }
        }

        let max_wave_ops = read_pipeline_max_inflight_ops().max(1);
        let wave_byte_budget = (self.buffer_pool.max_bytes / 2).max(1);
        let mut unit_cursor = 0usize;
        while unit_cursor < units.len() {
            let mut wave: Vec<(usize, ExtentStoreBufferLease)> = Vec::new();
            let mut wave_bytes = 0usize;
            while unit_cursor < units.len() && wave.len() < max_wave_ops {
                let read_len = units[unit_cursor].read_len();
                if !wave.is_empty() && wave_bytes.saturating_add(read_len) > wave_byte_budget {
                    break;
                }
                match self.buffer_pool.lease(read_len) {
                    Ok(buffer) => {
                        wave_bytes = wave_bytes.saturating_add(read_len);
                        wave.push((unit_cursor, buffer));
                        unit_cursor += 1;
                    }
                    Err(StoreError::Backpressure(_)) if !wave.is_empty() => break,
                    Err(error) => {
                        units[unit_cursor].mark_error(completed, results, &error);
                        unit_cursor += 1;
                    }
                }
            }
            if wave.is_empty() {
                continue;
            }
            let io_results = {
                let mut raw_reads = wave
                    .iter_mut()
                    .map(|(unit_idx, buffer)| {
                        let unit = &units[*unit_idx];
                        let first = &reads[unit.first_read_index()].1;
                        let offset = unit.read_offset();
                        let read_len = unit.read_len();
                        let (file, fixed_file_key, is_direct) = first
                            .direct_file
                            .as_ref()
                            .filter(|_| {
                                is_aligned_u64(offset)
                                    && is_aligned_u64(read_len as u64)
                                    && direct_payload_io_compatible(offset, &buffer[..read_len])
                            })
                            .map(|file| {
                                (
                                    file,
                                    ExtentStoreFixedFileKey::for_direct(first.locator.segment_id),
                                    true,
                                )
                            })
                            .unwrap_or((
                                &first.file,
                                ExtentStoreFixedFileKey::for_buffered(first.locator.segment_id),
                                false,
                            ));
                        ExtentStoreRawRead {
                            file,
                            fixed_file_key,
                            is_direct,
                            offset,
                            dst: &mut buffer[..read_len],
                        }
                    })
                    .collect::<Vec<_>>();
                self.read_exact_batch_at(&mut raw_reads)
            };
            for ((unit_idx, buffer), io_result) in wave.into_iter().zip(io_results) {
                let unit = &units[unit_idx];
                if let Err(error) = io_result {
                    unit.mark_error(completed, results, &error);
                    continue;
                }
                let unpack_result = match unit {
                    PackedExtentStoreReadUnit::Span {
                        blocks,
                        span_start,
                        span_end,
                    } => self.finish_packed_block_span(
                        reads,
                        blocks,
                        *span_start,
                        *span_end,
                        &buffer[..(*span_end - *span_start) as usize],
                    ),
                    PackedExtentStoreReadUnit::SingleBlock(block) => self
                        .finish_packed_block_group(
                            reads,
                            &block.indices,
                            &buffer[..block.record_len as usize],
                        ),
                };
                match unpack_result {
                    Ok(()) => unit.mark_ok(completed),
                    Err(error) => unit.mark_error(completed, results, &error),
                }
            }
        }
    }

    fn read_exact_batch_at(&self, ops: &mut [ExtentStoreRawRead<'_>]) -> Vec<Result<()>> {
        if ops.is_empty() {
            return Vec::new();
        }
        match &self.io {
            ExtentStoreIo::WorkerPair(pair) => {
                if !iouring_reads_enabled() && ops.iter().all(|op| !op.is_direct) {
                    if self.parallel_buffered_reads.enabled() && ops.len() >= 2 {
                        return self.parallel_buffered_reads.read_raw_batch(ops);
                    }
                    return ops
                        .iter_mut()
                        .map(|op| read_exact_at_blocking(op.file, op.offset, op.dst))
                        .collect();
                }
                let mut results = (0..ops.len()).map(|_| Ok(())).collect::<Vec<_>>();
                let mut offsets = vec![0usize; ops.len()];
                loop {
                    let mut pending_indices = Vec::new();
                    let mut submissions = Vec::new();
                    for (index, op) in ops.iter_mut().enumerate() {
                        if results[index].is_err() || offsets[index] >= op.dst.len() {
                            continue;
                        }
                        let done = offsets[index];
                        let remaining = (op.dst.len() - done).min(u32::MAX as usize);
                        let buf = op.dst[done..done + remaining].as_mut_ptr();
                        submissions.push(ExtentStoreIoSubmission {
                            op: ExtentStoreIoOp::Read {
                                fd: op.file.as_raw_fd(),
                                buf,
                                len: remaining as u32,
                                offset: op.offset.saturating_add(done as u64),
                                fixed_file_key: Some(op.fixed_file_key),
                                fixed_buffer: None,
                            },
                            len: remaining,
                        });
                        pending_indices.push(index);
                    }
                    if submissions.is_empty() {
                        break;
                    }
                    let completions = pair.read_worker.submit_batch(submissions);
                    let mut completion_iter = completions.into_iter();
                    for index in pending_indices {
                        match completion_iter.next() {
                            Some(Ok(0)) => {
                                results[index] = Err(StoreError::NotFound(
                                    "extent store read reached EOF".to_string(),
                                ));
                            }
                            Some(Ok(read)) => {
                                offsets[index] = offsets[index].saturating_add(read);
                            }
                            Some(Err(error)) => {
                                results[index] = Err(error);
                            }
                            None => {
                                results[index] = Err(StoreError::Transport(
                                    "extent store io worker returned too few read results"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                }
                results
            }
            ExtentStoreIo::Blocking(lock) => {
                let _blocking = lock.lock();
                ops.iter_mut()
                    .map(|op| read_exact_at_blocking(op.file, op.offset, op.dst))
                    .collect()
            }
        }
    }

    fn finish_packed_block_span(
        &self,
        reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
        blocks: &[PackedExtentStoreReadBlock],
        span_start: u64,
        span_end: u64,
        buffer: &[u8],
    ) -> Result<()> {
        let span_len = (span_end - span_start) as usize;
        let logical_reads = blocks
            .iter()
            .map(|block| block.packed_entry_count)
            .sum::<usize>();
        let requested_bytes = blocks.iter().map(|block| block.record_len).sum::<u64>() as usize;
        self.io_counters
            .record_coalesced_read_group(logical_reads, requested_bytes, span_len);
        let mut verified_blocks = BTreeSet::new();
        for block in blocks {
            let block_start = (block.offset - span_start) as usize;
            let block_end = block_start + block.record_len as usize;
            if block_end > buffer.len() {
                return Err(StoreError::NotFound(
                    "extent store packed span reached EOF".to_string(),
                ));
            }
            let block_buffer = &buffer[block_start..block_end];
            let first_locator = &reads[block.indices[0]].1.locator;
            validate_packed_block_buffer(block_buffer, first_locator)?;
            if verified_blocks.insert((block.offset, block.record_len)) {
                maybe_validate_packed_block_payload(block_buffer, first_locator)?;
            }
            read_packed_block_entries(block_buffer, reads, &block.indices)?;
        }
        Ok(())
    }

    fn finish_packed_block_group(
        &self,
        reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
        indices: &[usize],
        buffer: &[u8],
    ) -> Result<()> {
        let first_locator = reads[indices[0]].1.locator;
        let record_len = first_locator.record_len as usize;
        validate_packed_block_buffer(buffer, &first_locator)?;
        maybe_validate_packed_block_payload(buffer, &first_locator)?;
        self.io_counters.record_coalesced_read_group(
            indices.len(),
            indices
                .iter()
                .map(|index| reads[*index].1.locator.value_len as usize)
                .sum::<usize>(),
            record_len,
        );
        read_packed_block_entries(buffer, reads, indices)?;
        Ok(())
    }

    fn read_batch_at(&self, reads: &mut [(usize, ReservedExtentStoreRead<'_>)]) -> Vec<Result<()>> {
        let no_completed = vec![false; reads.len()];
        self.read_batch_at_with_completed(reads, &no_completed)
    }

    fn read_batch_at_with_completed(
        &self,
        reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
        already_completed: &[bool],
    ) -> Vec<Result<()>> {
        if !self.local_read_lanes.gds.enabled() && matches!(&self.io, ExtentStoreIo::WorkerPair(_))
        {
            if iouring_reads_enabled() {
                let worker = match &self.io {
                    ExtentStoreIo::WorkerPair(p) => &p.read_worker,
                    _ => unreachable!(),
                };
                return submit_read_batch_io_worker(worker, reads, already_completed);
            }
            return self.parallel_buffered_reads.read_batch(
                reads,
                already_completed,
                &self.io_counters,
            );
        }

        let gds_completed = self.try_gds_reads_with_completed(reads, already_completed);
        match &self.io {
            ExtentStoreIo::WorkerPair(pair) => {
                if iouring_reads_enabled() {
                    return submit_read_batch_io_worker(&pair.read_worker, reads, &gds_completed);
                }
                let all_buffered = reads.iter().enumerate().all(|(index, (_, read))| {
                    gds_completed.get(index).copied().unwrap_or(false)
                        || matches!(iouring_read_lane(read), ExtentStoreLocalReadLane::Buffered)
                });
                if all_buffered {
                    self.parallel_buffered_reads.read_batch(
                        reads,
                        &gds_completed,
                        &self.io_counters,
                    )
                } else {
                    submit_read_batch_io_worker(&pair.read_worker, reads, &gds_completed)
                }
            }
            ExtentStoreIo::Blocking(lock) => {
                let _blocking = lock.lock();
                let mut scratch = match ExtentStoreScratchWorkspace::new(&self.io_counters) {
                    Ok(scratch) => scratch,
                    Err(error) => {
                        return reads
                            .iter()
                            .enumerate()
                            .map(|(index, _)| {
                                if gds_completed.get(index).copied().unwrap_or(false) {
                                    Ok(())
                                } else {
                                    Err(StoreError::Transport(format!("{error}")))
                                }
                            })
                            .collect();
                    }
                };
                reads
                    .iter_mut()
                    .enumerate()
                    .map(|(index, (_, read))| {
                        if gds_completed.get(index).copied().unwrap_or(false) {
                            return Ok(());
                        }
                        let value_len = read.locator.value_len as usize;
                        match self.local_read_lanes.choose_read_lane(read) {
                            ExtentStoreLocalReadLane::IoUringDirect => {
                                let file = read
                                    .direct_file
                                    .as_ref()
                                    .expect("direct read lane requires direct file");
                                let direct_len = direct_read_len(
                                    &read.locator,
                                    read.dst,
                                    read.allow_padded_direct_read,
                                )
                                .expect("direct read lane requires compatible destination");
                                read_exact_direct_at_blocking(
                                    file,
                                    read.locator.offset + read.locator.value_offset,
                                    &mut read.dst[..direct_len],
                                )
                            }
                            ExtentStoreLocalReadLane::IoUringDirectScratch => {
                                let file = read
                                    .direct_file
                                    .as_ref()
                                    .expect("direct scratch read lane requires direct file");
                                read_exact_with_scratch_at_blocking(
                                    file,
                                    read.locator.offset + read.locator.value_offset,
                                    &mut read.dst[..value_len],
                                    &mut scratch,
                                )
                            }
                            ExtentStoreLocalReadLane::Buffered
                            | ExtentStoreLocalReadLane::GdsCuFile => read_exact_at_blocking(
                                &read.file,
                                read.locator.offset + read.locator.value_offset,
                                &mut read.dst[..value_len],
                            ),
                        }
                    })
                    .collect()
            }
        }
    }

    fn try_gds_reads_with_completed(
        &self,
        reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
        already_completed: &[bool],
    ) -> Vec<bool> {
        let mut completed = (0..reads.len())
            .map(|index| already_completed.get(index).copied().unwrap_or(false))
            .collect::<Vec<_>>();
        for (index, (_, read)) in reads.iter_mut().enumerate() {
            if completed[index] {
                continue;
            }
            match self.local_read_lanes.gds.eligible(read) {
                Ok(()) => {
                    let value_len = read.locator.value_len as usize;
                    let file = read
                        .direct_file
                        .as_ref()
                        .expect("GDS eligibility requires direct file");
                    self.io_counters.record_gds_read(value_len);
                    let result = self.local_read_lanes.gds.try_read(ExtentStoreGdsRead {
                        file,
                        segment_id: read.locator.segment_id,
                        offset: read.locator.offset + read.locator.value_offset,
                        dst: &mut read.dst[..value_len],
                    });
                    match result {
                        Ok(()) => {
                            completed[index] = true;
                        }
                        Err(error) => {
                            self.io_counters.record_gds_submit_error();
                            self.io_counters.record_gds_fallback_to_iouring();
                            warn!(
                                error = %error,
                                segment_id = read.locator.segment_id,
                                "extent store GDS read failed; falling back to io_uring lane"
                            );
                            self.record_iouring_read_lane(read);
                        }
                    }
                }
                Err(reason) => {
                    self.io_counters.record_gds_reject(reason);
                    self.record_iouring_read_lane(read);
                }
            }
        }
        completed
    }

    fn record_iouring_read_lane(&self, read: &ReservedExtentStoreRead<'_>) {
        self.io_counters
            .record_read_lane(iouring_read_lane(read), read.locator.value_len as usize);
    }

    fn submit_read(
        &self,
        file: &ExtentStoreFile,
        fixed_file_key: ExtentStoreFixedFileKey,
        offset: u64,
        payload: &mut [u8],
    ) -> Result<usize> {
        match &self.io {
            ExtentStoreIo::WorkerPair(pair) => {
                let op = ExtentStoreIoOp::Read {
                    fd: file.as_raw_fd(),
                    buf: payload.as_mut_ptr(),
                    len: payload.len() as u32,
                    offset,
                    fixed_file_key: Some(fixed_file_key),
                    fixed_buffer: None,
                };
                pair.read_worker.submit_read(op, payload.len())
            }
            ExtentStoreIo::Blocking(lock) => {
                let _blocking = lock.lock();
                file.read_at(payload, offset).map_err(|error| {
                    StoreError::Transport(format!("extent store blocking pread failed: {error}"))
                })
            }
        }
    }
}

fn discarded_extent_store_record_error(segment_id: u64) -> StoreError {
    StoreError::NotFound(format!(
        "extent store record in segment {segment_id} was discarded after a payload checksum mismatch"
    ))
}

fn validate_extent_store_locator(
    segment: &ExtentStoreSegment,
    locator: &ExtentStoreLocator,
) -> Result<()> {
    if segment
        .corrupt_records
        .contains(&(locator.offset, locator.record_len))
    {
        return Err(discarded_extent_store_record_error(locator.segment_id));
    }
    if extent_store_locator_deleted(segment, locator) {
        return Err(StoreError::NotFound(format!(
            "extent store locator in segment {} was deleted",
            locator.segment_id
        )));
    }
    if !extent_store_locator_within_segment(segment, locator)? {
        let locator_end = locator
            .offset
            .checked_add(locator.record_len)
            .ok_or_else(|| {
                StoreError::InvalidState("extent store locator bounds overflow".to_string())
            })?;
        let segment_len = segment.live_bytes.saturating_add(segment.dead_bytes);
        return Err(StoreError::InvalidState(format!(
            "extent store locator exceeds segment bounds: end {locator_end} segment_len {segment_len}"
        )));
    }
    let value_end = locator
        .value_offset
        .checked_add(locator.value_len)
        .ok_or_else(|| {
            StoreError::InvalidState("extent store value bounds overflow".to_string())
        })?;
    if value_end > locator.record_len {
        return Err(StoreError::InvalidState(format!(
            "extent store value exceeds record bounds: end {value_end} record_len {}",
            locator.record_len
        )));
    }
    Ok(())
}

fn extent_store_locator_within_segment(
    segment: &ExtentStoreSegment,
    locator: &ExtentStoreLocator,
) -> Result<bool> {
    let locator_end = locator
        .offset
        .checked_add(locator.record_len)
        .ok_or_else(|| {
            StoreError::InvalidState("extent store locator bounds overflow".to_string())
        })?;
    Ok(locator_end <= segment.live_bytes.saturating_add(segment.dead_bytes))
}

fn allocation_generation_for_sweep(
    segment: &ExtentStoreSegment,
    locator: &ExtentStoreLocator,
) -> Option<u64> {
    if let Some(generation) = segment.allocation_generations.get(&locator.offset) {
        return Some(*generation);
    }
    // Restart drops the in-memory map. A delete marker still has the allocation
    // generation, but only when that marker already identifies this locator.
    // A stale marker for a reused offset must not be applied to the new record.
    recorded_delete_generation(segment, locator)
}

fn recorded_delete_generation(
    segment: &ExtentStoreSegment,
    locator: &ExtentStoreLocator,
) -> Option<u64> {
    let mut found = None;
    for generation in deleted_extent_generations(segment, locator.offset, locator.record_len).chain(
        deleted_extent_generations(segment, locator.value_offset, locator.value_len),
    ) {
        let mut candidate = *locator;
        candidate.generation = generation;
        if !extent_store_locator_deleted(segment, &candidate) {
            continue;
        }
        match found {
            None => found = Some(generation),
            Some(existing) if existing == generation => {}
            Some(_) => return None,
        }
    }
    found
}

fn deleted_extent_generations(
    segment: &ExtentStoreSegment,
    offset: u64,
    len: u64,
) -> impl Iterator<Item = u64> + '_ {
    let start = ExtentStoreDeletedExtent {
        offset,
        len,
        generation: 0,
    };
    let end = ExtentStoreDeletedExtent {
        offset,
        len,
        generation: u64::MAX,
    };
    segment
        .deleted_extents
        .range(start..=end)
        .map(|extent| extent.generation)
}

fn extent_store_locator_deleted(
    segment: &ExtentStoreSegment,
    locator: &ExtentStoreLocator,
) -> bool {
    if segment
        .deleted_extents
        .contains(&deleted_record_extent(locator))
    {
        return true;
    }
    if !segment
        .packed_blocks
        .contains_key(&(locator.offset, locator.record_len))
    {
        return false;
    }
    segment
        .deleted_extents
        .contains(&deleted_value_extent(locator))
}

fn deleted_record_extent(locator: &ExtentStoreLocator) -> ExtentStoreDeletedExtent {
    ExtentStoreDeletedExtent {
        offset: locator.offset,
        len: locator.record_len,
        generation: locator.generation,
    }
}

fn deleted_value_extent(locator: &ExtentStoreLocator) -> ExtentStoreDeletedExtent {
    ExtentStoreDeletedExtent {
        offset: locator.value_offset,
        len: locator.value_len,
        generation: locator.generation,
    }
}

struct ExtentStoreDeleteResult {
    free_extent: Option<(u64, u64)>,
}

fn apply_delete_to_segment(
    segment: &mut ExtentStoreSegment,
    locator: &ExtentStoreLocator,
) -> Option<ExtentStoreDeleteResult> {
    // The discarded mark is only a recovery-time read barrier. Once the
    // locator is deleted, the slot is the free list's to reuse.
    segment
        .corrupt_records
        .remove(&(locator.offset, locator.record_len));
    if segment
        .packed_blocks
        .contains_key(&(locator.offset, locator.record_len))
    {
        if !segment
            .deleted_extents
            .insert(deleted_value_extent(locator))
        {
            return None;
        }
        let state = segment
            .packed_blocks
            .get_mut(&(locator.offset, locator.record_len))
            .expect("packed block state exists");
        state.live_count = state.live_count.saturating_sub(1);
        state.live_value_bytes = state.live_value_bytes.saturating_sub(locator.value_len);
        state.dead_value_bytes = state.dead_value_bytes.saturating_add(locator.value_len);
        let free_extent = if state.live_count == 0 {
            segment.live_bytes = segment.live_bytes.saturating_sub(locator.record_len);
            segment.dead_bytes = segment.dead_bytes.saturating_add(locator.record_len);
            Some((locator.offset, locator.record_len))
        } else {
            None
        };
        return Some(ExtentStoreDeleteResult { free_extent });
    }
    if !segment
        .deleted_extents
        .insert(deleted_record_extent(locator))
    {
        return None;
    }
    segment.live_bytes = segment.live_bytes.saturating_sub(locator.record_len);
    segment.dead_bytes = segment.dead_bytes.saturating_add(locator.record_len);
    Some(ExtentStoreDeleteResult {
        free_extent: Some((locator.offset, locator.record_len)),
    })
}

fn apply_committed_delete_locked(
    inner: &mut ExtentStoreEngineInner,
    locator: &ExtentStoreLocator,
    next_generation: u64,
) -> Result<(bool, bool)> {
    inner.generation = inner.generation.max(next_generation);
    let Some(segment) = inner.segments.get(&locator.segment_id) else {
        return Ok((false, false));
    };
    if extent_store_locator_deleted(segment, locator) {
        return Ok((false, false));
    }
    if !extent_store_locator_within_segment(segment, locator)? {
        return Ok((false, false));
    }
    let Some(segment) = inner.segments.get_mut(&locator.segment_id) else {
        return Ok((false, false));
    };
    let Some(delete_result) = apply_delete_to_segment(segment, locator) else {
        return Ok((false, false));
    };
    Ok((true, delete_result.free_extent.is_some()))
}

fn complete_pending_delete_locked(
    inner: &mut ExtentStoreEngineInner,
    key: (u64, u64, u64),
    free_extent: bool,
) -> Option<(u64, ExtentStoreSegment)> {
    let pending = inner
        .pending_deletes
        .get_mut(&key)
        .expect("pending extent store delete should be registered");
    pending.free_extent |= free_extent;
    debug_assert!(pending.waiters > 0);
    pending.waiters -= 1;
    if pending.waiters != 0 {
        return None;
    }
    let pending = inner
        .pending_deletes
        .remove(&key)
        .expect("completed extent store delete should be registered");
    if !pending.free_extent {
        return None;
    }
    let (segment_id, offset, len) = key;
    let segment = inner.segments.get(&segment_id)?;
    if segment.live_bytes == 0 && segment_id != inner.active_segment_id {
        let segment = inner
            .segments
            .remove(&segment_id)
            .expect("dead extent store segment should be open");
        inner.free_extents.remove_segment(segment_id);
        Some((segment_id, segment))
    } else {
        inner.free_extents.insert_exact(segment_id, offset, len);
        None
    }
}

struct EncodedExtentStoreRecordReservation<'a> {
    encoded: EncodedExtentStoreRecord<'a>,
    result_locators: Vec<(usize, ExtentStoreLocator)>,
}

struct RecoveredPackedRecordPayload<'a> {
    file: &'a ExtentStoreFile,
    segment_id: u64,
    offset: u64,
    record_len: u64,
    value_offset: u64,
    value_len: u64,
    checksum: Option<u64>,
    entry_count: u64,
}

struct ExtentStoreRecordReservationContext<'a, 'b> {
    inner: &'a mut ExtentStoreEngineInner,
    root: &'a ExtentStorePath,
    counters: &'a ExtentStoreIoCounters,
    results: &'a mut [Result<String>],
    reserved: &'a mut Vec<(usize, ReservedExtentStoreWrite<'b>)>,
    dead_non_active_segments: &'a mut Vec<u64>,
    record_stage: &'a mut dyn FnMut(&'static str, std::time::Duration),
    sector_writes: bool,
}

struct ExtentStoreRecordAllocation {
    segment_id: u64,
    offset: u64,
    generation: u64,
    file: Arc<ExtentStoreFile>,
    direct_file: Option<Arc<ExtentStoreFile>>,
}

fn next_extent_store_generation_after(generation: u64) -> Result<u64> {
    generation
        .checked_add(1)
        .ok_or_else(|| StoreError::InvalidState("extent store generation overflow".to_string()))
}

fn reserve_extent_store_generation(inner: &mut ExtentStoreEngineInner) -> Result<u64> {
    let generation = inner.generation.max(1);
    inner.generation = next_extent_store_generation_after(generation)?;
    Ok(generation)
}

/// Sector-granular writes leave the slot padding unwritten, so the file length
/// has to be extended to the slot end explicitly: readers still address whole
/// slots and would otherwise stop at EOF. Extending the length moves no data,
/// so the padding stays a hole instead of a written zero range.
fn ensure_sector_write_slot_len(segment: &ExtentStoreSegment, slot_end: u64) -> Result<()> {
    let current_len = segment
        .file
        .metadata()
        .map_err(|error| {
            StoreError::Transport(format!(
                "failed to stat extent store segment {}: {error}",
                segment.path.display()
            ))
        })?
        .len();
    if current_len >= slot_end {
        return Ok(());
    }
    segment.file.set_len(slot_end).map_err(|error| {
        StoreError::Transport(format!(
            "failed to extend extent store segment {}: {error}",
            segment.path.display()
        ))
    })
}
fn reserve_extent_store_record_space(
    inner: &mut ExtentStoreEngineInner,
    root: &ExtentStorePath,
    counters: &ExtentStoreIoCounters,
    dead_non_active_segments: &mut Vec<u64>,
    record_stage: &mut dyn FnMut(&'static str, std::time::Duration),
    record_len: u64,
    sector_writes: bool,
) -> Result<ExtentStoreRecordAllocation> {
    if let Some((segment_id, offset)) = inner
        .free_extents
        .take_exact_aligned_excluding(record_len, &inner.sweeping_segments)
    {
        if !inner.segments.contains_key(&segment_id) {
            inner
                .free_extents
                .insert_exact(segment_id, offset, record_len);
            return Err(StoreError::InvalidState(format!(
                "reused extent store segment {segment_id} is not open"
            )));
        }
        let generation = match reserve_extent_store_generation(inner) {
            Ok(generation) => generation,
            Err(error) => {
                inner
                    .free_extents
                    .insert_exact(segment_id, offset, record_len);
                return Err(error);
            }
        };
        let segment = inner
            .segments
            .get_mut(&segment_id)
            .expect("reused extent store segment was checked");
        segment.live_bytes = segment.live_bytes.saturating_add(record_len);
        segment.dead_bytes = segment.dead_bytes.saturating_sub(record_len);
        segment.last_allocated_at = std::time::SystemTime::now();
        segment.allocation_generations.insert(offset, generation);
        return Ok(ExtentStoreRecordAllocation {
            segment_id,
            offset,
            generation,
            file: segment.file.clone(),
            direct_file: segment.direct_file.clone(),
        });
    }

    let active_write_end = inner.active_offset.checked_add(record_len).ok_or_else(|| {
        StoreError::InvalidState("extent store active write offset overflow".to_string())
    })?;
    if active_write_end > inner.segment_size {
        let next_segment_id = inner.active_segment_id.checked_add(1).ok_or_else(|| {
            StoreError::InvalidState("extent store segment id overflow".to_string())
        })?;
        let rollover_started = std::time::Instant::now();
        let old_segment_id = inner.active_segment_id;
        let mut segment = open_segment(root, next_segment_id, inner.segment_size)?;
        ensure_segment_allocated(
            &mut segment,
            record_len,
            inner.segment_size,
            segment_preallocate_enabled(),
        )?;
        let rollover_elapsed = rollover_started.elapsed();
        counters.record_segment_rollover(rollover_elapsed);
        record_stage("engine_reserve_rollover_open", rollover_elapsed);
        if inner
            .segments
            .get(&old_segment_id)
            .is_some_and(|segment| segment.live_bytes == 0)
        {
            dead_non_active_segments.push(old_segment_id);
        }
        inner.active_segment_id = next_segment_id;
        inner.active_offset = 0;
        inner.segments.insert(next_segment_id, segment);
    }

    let segment_id = inner.active_segment_id;
    let offset = inner.active_offset;
    let write_end = offset.checked_add(record_len).ok_or_else(|| {
        StoreError::InvalidState("extent store write offset overflow".to_string())
    })?;
    {
        let Some(segment) = inner.segments.get_mut(&segment_id) else {
            return Err(StoreError::InvalidState(format!(
                "active extent store segment {segment_id} is not open"
            )));
        };
        ensure_segment_allocated(
            segment,
            write_end,
            inner.segment_size,
            segment_preallocate_enabled(),
        )?;
        if sector_writes {
            ensure_sector_write_slot_len(segment, write_end)?;
        }
    }
    let generation = reserve_extent_store_generation(inner)?;
    inner.active_offset = write_end;
    let segment = inner
        .segments
        .get_mut(&segment_id)
        .expect("active extent store segment was checked");
    segment.live_bytes = segment.live_bytes.saturating_add(record_len);
    segment.last_allocated_at = std::time::SystemTime::now();
    segment.allocation_generations.insert(offset, generation);
    Ok(ExtentStoreRecordAllocation {
        segment_id,
        offset,
        generation,
        file: segment.file.clone(),
        direct_file: segment.direct_file.clone(),
    })
}

fn reserve_encoded_extent_store_record<'record>(
    context: &mut ExtentStoreRecordReservationContext<'_, 'record>,
    index: usize,
    reservation: EncodedExtentStoreRecordReservation<'record>,
) {
    let EncodedExtentStoreRecordReservation {
        encoded,
        result_locators,
    } = reservation;
    let inner = &mut *context.inner;
    let allocation = match reserve_extent_store_record_space(
        inner,
        context.root,
        context.counters,
        context.dead_non_active_segments,
        context.record_stage,
        encoded.record_len,
        context.sector_writes,
    ) {
        Ok(allocation) => allocation,
        Err(error) => {
            context.results[index] = Err(error);
            return;
        }
    };
    let segment_id = allocation.segment_id;
    let offset = allocation.offset;
    let generation = allocation.generation;
    let Some(segment) = inner.segments.get_mut(&segment_id) else {
        context.results[index] = Err(StoreError::InvalidState(format!(
            "reserved extent store segment {segment_id} is not open"
        )));
        return;
    };
    segment.packed_blocks.remove(&(offset, encoded.record_len));
    if encoded.entry_count > 1 {
        segment.packed_blocks.insert(
            (offset, encoded.record_len),
            PackedBlockLiveState {
                entry_count: encoded.entry_count,
                live_count: encoded.entry_count,
                live_value_bytes: encoded.value_len,
                dead_value_bytes: 0,
            },
        );
    }
    let file = allocation.file;
    let direct_file = allocation.direct_file;
    let block_locator = ExtentStoreLocator {
        segment_id,
        offset,
        record_len: encoded.record_len,
        value_offset: encoded.value_offset,
        value_len: encoded.value_len,
        generation,
    };
    let locators = if result_locators.is_empty() {
        vec![(index, block_locator)]
    } else {
        result_locators
            .into_iter()
            .map(|(result_index, mut locator)| {
                locator.segment_id = segment_id;
                locator.offset = offset;
                locator.record_len = encoded.record_len;
                locator.generation = generation;
                (result_index, locator)
            })
            .collect()
    };
    context.reserved.push((
        index,
        ReservedExtentStoreWrite {
            locator: block_locator,
            result_locators: locators,
            file,
            direct_file,
            record: encoded,
        },
    ));
}

fn with_disjoint_cold_read_buffers(
    reads: &mut [ColdObjectRead<'_, '_>],
    indices: Vec<usize>,
    f: impl FnOnce(&mut [ExtentStoreRead<'_>]) -> Vec<Result<Option<usize>>>,
) -> Vec<(usize, Result<Option<usize>>)> {
    let metadata = indices
        .iter()
        .map(|index| {
            (
                *index,
                reads[*index].cold_backing.object_locator.clone(),
                reads[*index].cold_backing.length,
                reads[*index].allow_intermediate_buffer,
                reads[*index].allow_padded_direct_read,
            )
        })
        .collect::<Vec<_>>();
    let mut slots = reads
        .iter_mut()
        .map(|read| Some(&mut *read.dst))
        .collect::<Vec<_>>();
    let mut read_requests = metadata
        .iter()
        .map(
            |(
                index,
                locator,
                expected_len,
                allow_intermediate_buffer,
                allow_padded_direct_read,
            )| {
                let dst = slots[*index]
                    .take()
                    .expect("each cold backend batch read index should be unique");
                ExtentStoreRead {
                    locator,
                    expected_len: *expected_len,
                    dst,
                    allow_intermediate_buffer: *allow_intermediate_buffer,
                    allow_padded_direct_read: *allow_padded_direct_read,
                }
            },
        )
        .collect::<Vec<_>>();
    let results = f(&mut read_requests);
    metadata
        .into_iter()
        .zip(results)
        .map(|((index, _, _, _, _), result)| (index, result))
        .collect()
}

pub(super) struct AlignedExtentStoreBuffer {
    ptr: *mut u8,
    len: usize,
}

unsafe impl Send for AlignedExtentStoreBuffer {}

impl AlignedExtentStoreBuffer {
    fn zeroed(len: usize) -> Result<Self> {
        let buffer = Self::uninitialized(len)?;
        unsafe {
            std::ptr::write_bytes(buffer.ptr, 0, buffer.len);
        }
        Ok(buffer)
    }

    fn uninitialized(len: usize) -> Result<Self> {
        if len == 0 {
            return Ok(Self {
                ptr: std::ptr::NonNull::<u8>::dangling().as_ptr(),
                len,
            });
        }
        let mut ptr = std::ptr::null_mut();
        let result =
            unsafe { libc::posix_memalign(&mut ptr, EXTENT_STORE_ALIGNMENT as usize, len) };
        if result != 0 {
            return Err(StoreError::Transport(format!(
                "failed to allocate aligned extent store buffer: {}",
                io::Error::from_raw_os_error(result)
            )));
        }
        Ok(Self {
            ptr: ptr.cast::<u8>(),
            len,
        })
    }

    fn ensure_uninitialized_len(&mut self, len: usize) -> Result<bool> {
        if self.len >= len {
            return Ok(false);
        }
        *self = Self::uninitialized(len)?;
        Ok(len != 0)
    }
}

struct ExtentStoreScratchWorkspace<'a> {
    write: AlignedExtentStoreBuffer,
    read: AlignedExtentStoreBuffer,
    counters: &'a ExtentStoreIoCounters,
}

impl<'a> ExtentStoreScratchWorkspace<'a> {
    fn new(counters: &'a ExtentStoreIoCounters) -> Result<Self> {
        Ok(Self {
            write: AlignedExtentStoreBuffer::zeroed(0)?,
            read: AlignedExtentStoreBuffer::zeroed(0)?,
            counters,
        })
    }

    fn materialize_record<'b>(
        &'b mut self,
        record: &EncodedExtentStoreRecord<'_>,
    ) -> Result<&'b [u8]> {
        let len = record.record_len as usize;
        let allocated = self.write.ensure_uninitialized_len(len)?;
        if allocated {
            self.counters.record_scratch_alloc(len);
        }
        materialize_direct_record_into(record, &mut self.write)?;
        Ok(&self.write[..len])
    }

    fn read_buffer(&mut self, len: usize) -> Result<&mut [u8]> {
        let allocated = self.read.ensure_uninitialized_len(len)?;
        if allocated {
            self.counters.record_scratch_alloc(len);
        }
        Ok(&mut self.read[..len])
    }
}

impl Deref for AlignedExtentStoreBuffer {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl DerefMut for AlignedExtentStoreBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }
}

impl Drop for AlignedExtentStoreBuffer {
    fn drop(&mut self) {
        if self.len != 0 {
            unsafe {
                libc::free(self.ptr.cast::<c_void>());
            }
        }
    }
}

#[cfg_attr(test, allow(dead_code))]
fn direct_file_for_write<'a>(
    write: &'a ReservedExtentStoreWrite<'_>,
) -> Option<&'a ExtentStoreFile> {
    let max_scratch_record_len = env_u64(
        EXTENT_STORE_DIRECT_SCRATCH_MAX_WRITE_BYTES_ENV,
        EXTENT_STORE_DIRECT_SCRATCH_DEFAULT_MAX_RECORD_LEN,
    )
    .min(EXTENT_STORE_DIRECT_SCRATCH_MAX_RECORD_LEN);
    write.direct_file.as_deref().filter(|_| {
        is_aligned_u64(write.locator.offset)
            && is_aligned_u64(write.record.record_len)
            && write.record.record_len <= max_scratch_record_len
    })
}

fn write_lane(write: &ReservedExtentStoreWrite<'_>) -> ExtentStoreWriteLane {
    if write.direct_file.is_some()
        && direct_record_io_compatible(write.locator.offset, &write.record)
    {
        ExtentStoreWriteLane::Direct
    } else {
        ExtentStoreWriteLane::Buffered
    }
}

#[cfg_attr(test, allow(dead_code))]
fn direct_record_io_compatible(offset: u64, record: &EncodedExtentStoreRecord<'_>) -> bool {
    let granularity = record.write_granularity();
    is_aligned_u64(offset)
        && is_aligned_u64(record.record_len)
        && write_iovec_compatible(record.header_window(), granularity)
        && record.payload.io_compatible(granularity)
        && write_iovec_compatible(record.tail_padding(), granularity)
}

fn write_iovec_compatible(buffer: &[u8], granularity: u64) -> bool {
    buffer.is_empty()
        || (is_aligned_usize(buffer.as_ptr() as usize)
            && (buffer.len() as u64).is_multiple_of(granularity))
}

fn direct_payload_io_compatible(offset: u64, payload: &[u8]) -> bool {
    is_aligned_u64(offset) && direct_iovec_compatible(payload)
}

fn direct_read_len(
    locator: &ExtentStoreLocator,
    dst: &[u8],
    allow_padded_direct_read: bool,
) -> Option<usize> {
    if !direct_reads_enabled() || !is_aligned_usize(dst.as_ptr() as usize) {
        return None;
    }
    let payload_start = locator.offset.checked_add(locator.value_offset)?;
    if !is_aligned_u64(payload_start) {
        return None;
    }
    let aligned_len = align_up(locator.value_len, EXTENT_STORE_ALIGNMENT);
    let aligned_len = usize::try_from(aligned_len).ok()?;
    if locator.value_len as usize != aligned_len && !allow_padded_direct_read {
        return None;
    }
    if dst.len() < aligned_len {
        return None;
    }
    let physical_available = locator.record_len.checked_sub(locator.value_offset)?;
    if aligned_len as u64 > physical_available {
        return None;
    }
    Some(aligned_len)
}

fn direct_iovec_compatible(buffer: &[u8]) -> bool {
    buffer.is_empty()
        || (is_aligned_usize(buffer.as_ptr() as usize) && is_aligned_usize(buffer.len()))
}

fn is_aligned_u64(value: u64) -> bool {
    value.is_multiple_of(EXTENT_STORE_ALIGNMENT)
}

fn is_aligned_usize(value: usize) -> bool {
    value.is_multiple_of(EXTENT_STORE_ALIGNMENT as usize)
}

#[cfg_attr(not(test), allow(dead_code))]
fn materialize_direct_record(
    arena: &std::sync::Arc<ExtentStoreScratchArena>,
    record: &EncodedExtentStoreRecord<'_>,
) -> Result<ExtentStoreScratchRecord> {
    let record_len = record.record_len as usize;
    let mut buffer = arena.lease(record_len)?;
    materialize_direct_record_into(record, &mut buffer)?;
    Ok(ExtentStoreScratchRecord { buffer, record_len })
}

fn materialize_direct_record_into(
    record: &EncodedExtentStoreRecord<'_>,
    buffer: &mut [u8],
) -> Result<()> {
    let record_len = record.record_len as usize;
    if buffer.len() < record_len {
        return Err(StoreError::InvalidState(format!(
            "extent store direct scratch too small: need {record_len} actual {}",
            buffer.len()
        )));
    }
    let value_offset = record.value_offset as usize;
    buffer[..record.prefix.len()].copy_from_slice(&record.prefix);
    let value_end = value_offset
        .checked_add(record.value_len as usize)
        .ok_or_else(|| StoreError::InvalidState("extent store value range overflow".to_string()))?;
    if value_end > record_len {
        return Err(StoreError::InvalidState(
            "extent store value range exceeds record".to_string(),
        ));
    }
    record
        .payload
        .copy_into(&mut buffer[value_offset..value_end])?;
    let suffix_start = value_end;
    buffer[suffix_start..suffix_start + record.suffix_padding.len()]
        .copy_from_slice(&record.suffix_padding);
    Ok(())
}

fn write_direct_record_blocking(
    file: &ExtentStoreFile,
    offset: u64,
    record: &EncodedExtentStoreRecord<'_>,
    scratch: &mut ExtentStoreScratchWorkspace,
) -> Result<()> {
    let direct_record = scratch.materialize_record(record)?;
    write_all_direct_at_blocking(file, offset, direct_record)
}

fn write_all_direct_at_blocking(
    file: &ExtentStoreFile,
    mut offset: u64,
    mut payload: &[u8],
) -> Result<()> {
    while !payload.is_empty() {
        let written = file.write_at(payload, offset).map_err(|error| {
            StoreError::Transport(format!(
                "extent store blocking direct pwrite failed: {error}"
            ))
        })?;
        if written == 0 {
            return Err(StoreError::Transport(
                "extent store direct write completed with zero bytes".to_string(),
            ));
        }
        if written < payload.len() && !written.is_multiple_of(EXTENT_STORE_ALIGNMENT as usize) {
            return Err(StoreError::Transport(format!(
                "extent store blocking direct write completed at unaligned boundary: {written} bytes"
            )));
        }
        offset = offset.saturating_add(written as u64);
        payload = &payload[written..];
    }
    Ok(())
}

fn write_buffered_batch_blocking(
    writes: &mut [(usize, ReservedExtentStoreWrite<'_>)],
) -> Vec<Result<()>> {
    writes
        .iter()
        .map(|(_, write)| {
            write_vectored_all_at_blocking(&write.file, write.locator.offset, &write.record)
        })
        .collect()
}

fn should_use_pinned_mmap_for_pinned_reads(
    reads: &[ColdObjectPinnedRead<'_>],
    access_tracker: &Mutex<ExtentStorePinnedAccessTracker>,
) -> bool {
    if !pinned_cold_ordinary_fallback_enabled() || reads.len() < 2 {
        record_pinned_access_batch(reads, access_tracker);
        return false;
    }
    let mut locators = Vec::with_capacity(reads.len());
    let mut total_value_bytes = 0u64;
    for read in reads {
        if !ExtentStoreEngine::is_extent_store_locator(&read.cold_backing.object_locator) {
            record_pinned_access_batch(reads, access_tracker);
            return false;
        }
        let Ok(locator) = ExtentStoreLocator::decode(&read.cold_backing.object_locator) else {
            record_pinned_access_batch(reads, access_tracker);
            return false;
        };
        if locator.value_len != read.cold_backing.length {
            record_pinned_access_batch(reads, access_tracker);
            return false;
        }
        total_value_bytes = total_value_bytes.saturating_add(locator.value_len);
        locators.push((read.cold_backing.object_locator.as_str(), locator));
    }
    if total_value_bytes < EXTENT_STORE_PINNED_COLD_ORDINARY_MIN_BATCH_BYTES {
        record_pinned_access_batch(reads, access_tracker);
        return false;
    }
    let mut sorted = locators
        .iter()
        .map(|(_, locator)| *locator)
        .collect::<Vec<_>>();
    sorted.sort_by_key(|locator| (locator.segment_id, locator.offset));
    let mut previous_segment_id = sorted[0].segment_id;
    let mut previous_end = sorted[0].offset.saturating_add(sorted[0].record_len);
    for locator in sorted.iter().skip(1) {
        if locator.segment_id != previous_segment_id {
            previous_segment_id = locator.segment_id;
            previous_end = locator.offset.saturating_add(locator.record_len);
            continue;
        }
        if locator.offset < previous_end {
            record_pinned_access_batch(reads, access_tracker);
            return false;
        }
        if locator.offset.saturating_sub(previous_end)
            > EXTENT_STORE_PINNED_COLD_ORDINARY_MAX_GAP_BYTES
        {
            record_pinned_access_batch(reads, access_tracker);
            return false;
        }
        previous_end = locator.offset.saturating_add(locator.record_len);
    }
    let mut tracker = access_tracker.lock();
    let repeated_count = locators
        .iter()
        .filter(|(locator, _)| tracker.last_batch.contains(*locator))
        .count();
    tracker.last_batch.clear();
    for (locator, _) in locators {
        tracker.last_batch.insert(locator.to_string());
    }
    repeated_count * 2 >= reads.len()
}

fn record_pinned_access_batch(
    reads: &[ColdObjectPinnedRead<'_>],
    access_tracker: &Mutex<ExtentStorePinnedAccessTracker>,
) {
    let mut tracker = access_tracker.lock();
    tracker.last_batch.clear();
    for read in reads {
        tracker
            .last_batch
            .insert(read.cold_backing.object_locator.clone());
    }
}

fn prefetch_pinned_read_files(
    reads: &[ReservedExtentStorePinnedRead],
    mode: ExtentStorePinnedPrefetchMode,
) {
    let mut ranges = reads
        .iter()
        .filter_map(|read| {
            pinned_value_range(read)
                .map(|(offset, len)| (read.file.clone(), read.locator.segment_id, offset, len))
        })
        .collect::<Vec<_>>();
    ranges.sort_by_key(|(_, segment_id, offset, _)| (*segment_id, *offset));
    let mut cursor = 0usize;
    while cursor < ranges.len() {
        let (file, segment_id, offset, mut len) = ranges[cursor].clone();
        cursor += 1;
        while cursor < ranges.len()
            && ranges[cursor].1 == segment_id
            && Arc::ptr_eq(&ranges[cursor].0, &file)
            && ranges[cursor].2 >= offset
            && ranges[cursor].2.saturating_sub(offset.saturating_add(len))
                <= EXTENT_STORE_PINNED_PREFETCH_MAX_GAP_BYTES
        {
            let end = ranges[cursor].2.saturating_add(ranges[cursor].3);
            len = end.saturating_sub(offset);
            cursor += 1;
        }
        match mode {
            ExtentStorePinnedPrefetchMode::Fadvise => {
                let _ = unsafe {
                    libc::posix_fadvise(
                        file.as_raw_fd(),
                        offset as libc::off_t,
                        len as libc::off_t,
                        libc::POSIX_FADV_WILLNEED,
                    )
                };
            }
            ExtentStorePinnedPrefetchMode::Readahead => {
                let _ = unsafe {
                    libc::readahead(
                        file.as_raw_fd(),
                        offset as libc::off64_t,
                        len as libc::size_t,
                    )
                };
            }
            _ => {}
        }
    }
}

fn prefetch_pinned_read_mapping(
    mapping: &ExtentStoreMmap,
    read: &ReservedExtentStorePinnedRead,
    mode: ExtentStorePinnedPrefetchMode,
) -> Result<()> {
    let Some((offset, len)) = pinned_value_range(read) else {
        return Ok(());
    };
    let payload = mapping.slice(offset as usize, len as usize)?;
    match mode {
        ExtentStorePinnedPrefetchMode::Madvise => {
            let _ = unsafe {
                libc::madvise(
                    payload.as_ptr().cast_mut().cast(),
                    payload.len(),
                    libc::MADV_WILLNEED,
                )
            };
        }
        ExtentStorePinnedPrefetchMode::Touch => {
            let mut checksum = 0u8;
            for byte in payload.iter().step_by(4096) {
                checksum ^= *byte;
            }
            std::hint::black_box(checksum);
        }
        _ => {}
    }
    Ok(())
}

fn pinned_value_range(read: &ReservedExtentStorePinnedRead) -> Option<(u64, u64)> {
    let offset = read.locator.offset.checked_add(read.locator.value_offset)?;
    let len = read.locator.value_len;
    if len == 0 || offset > libc::off_t::MAX as u64 || len > libc::off_t::MAX as u64 {
        return None;
    }
    Some((offset, len))
}

fn read_buffered_batch_blocking_serial(
    reads: &mut [(usize, ReservedExtentStoreRead<'_>)],
    completed: &[bool],
    counters: &ExtentStoreIoCounters,
) -> Vec<Result<()>> {
    reads
        .iter_mut()
        .enumerate()
        .map(|(index, (_, read))| {
            read_buffered_one(
                read,
                completed.get(index).copied().unwrap_or(false),
                counters,
            )
        })
        .collect()
}

fn read_buffered_one(
    read: &mut ReservedExtentStoreRead<'_>,
    completed: bool,
    counters: &ExtentStoreIoCounters,
) -> Result<()> {
    if completed {
        return Ok(());
    }
    let value_len = read.locator.value_len as usize;
    counters.record_buffered_read(value_len);
    read_exact_at_blocking(
        &read.file,
        read.locator.offset + read.locator.value_offset,
        &mut read.dst[..value_len],
    )
}

fn write_all_at_blocking(
    file: &ExtentStoreFile,
    mut offset: u64,
    mut payload: &[u8],
) -> Result<()> {
    while !payload.is_empty() {
        let written = file.write_at(payload, offset).map_err(|error| {
            StoreError::Transport(format!("extent store blocking pwrite failed: {error}"))
        })?;
        if written == 0 {
            return Err(StoreError::Transport(
                "extent store write completed with zero bytes".to_string(),
            ));
        }
        offset = offset.saturating_add(written as u64);
        payload = &payload[written..];
    }
    Ok(())
}

fn write_vectored_all_at_blocking(
    file: &ExtentStoreFile,
    offset: u64,
    record: &EncodedExtentStoreRecord<'_>,
) -> Result<()> {
    write_chunks_at_blocking(file, offset, record, false)
}

fn write_chunks_at_blocking(
    file: &ExtentStoreFile,
    offset: u64,
    record: &EncodedExtentStoreRecord<'_>,
    direct: bool,
) -> Result<()> {
    let mut written = 0usize;
    while let Some((delta, chunk_len, skip)) = record.chunk_at(written) {
        let iovecs = record.chunk_iovecs(delta, skip);
        let result = unsafe {
            libc::pwritev(
                file.as_raw_fd(),
                iovecs.as_ptr(),
                iovecs.len() as i32,
                (offset + delta + skip as u64) as libc::off_t,
            )
        };
        if result < 0 {
            return Err(StoreError::Transport(format!(
                "extent store blocking pwritev failed: {}",
                io::Error::last_os_error()
            )));
        }
        if result == 0 {
            return Err(StoreError::Transport(
                "extent store write completed with zero bytes".to_string(),
            ));
        }
        let result = result as usize;
        if direct
            && result < chunk_len - skip
            && !result.is_multiple_of(record.write_granularity() as usize)
        {
            return Err(StoreError::Transport(format!(
                "extent store blocking direct write completed at unaligned boundary: {result} bytes"
            )));
        }
        written = written.saturating_add(result);
    }
    Ok(())
}

fn write_vectored_all_direct_at_blocking(
    file: &ExtentStoreFile,
    offset: u64,
    record: &EncodedExtentStoreRecord<'_>,
) -> Result<()> {
    write_chunks_at_blocking(file, offset, record, true)
}

fn read_exact_with_scratch_at_blocking(
    file: &ExtentStoreFile,
    offset: u64,
    payload: &mut [u8],
    scratch: &mut ExtentStoreScratchWorkspace,
) -> Result<()> {
    let aligned_len = align_up(payload.len() as u64, EXTENT_STORE_ALIGNMENT) as usize;
    let scratch = scratch.read_buffer(aligned_len)?;
    read_exact_direct_at_blocking(file, offset, scratch)?;
    payload.copy_from_slice(&scratch[..payload.len()]);
    Ok(())
}

fn read_exact_direct_at_blocking(
    file: &ExtentStoreFile,
    mut offset: u64,
    mut payload: &mut [u8],
) -> Result<()> {
    while !payload.is_empty() {
        let read = file.read_at(payload, offset).map_err(|error| {
            StoreError::Transport(format!(
                "extent store blocking direct pread failed: {error}"
            ))
        })?;
        if read == 0 {
            return Err(StoreError::NotFound(
                "extent store direct read reached EOF".to_string(),
            ));
        }
        if read < payload.len() && !read.is_multiple_of(EXTENT_STORE_ALIGNMENT as usize) {
            return Err(StoreError::Transport(format!(
                "extent store blocking direct read completed at unaligned boundary: {read} bytes"
            )));
        }
        offset = offset.saturating_add(read as u64);
        let (_, rest) = payload.split_at_mut(read);
        payload = rest;
    }
    Ok(())
}

fn read_exact_at_blocking(
    file: &ExtentStoreFile,
    mut offset: u64,
    mut payload: &mut [u8],
) -> Result<()> {
    while !payload.is_empty() {
        let read = file.read_at(payload, offset).map_err(|error| {
            StoreError::Transport(format!("extent store blocking pread failed: {error}"))
        })?;
        if read == 0 {
            return Err(StoreError::NotFound(
                "extent store read reached EOF".to_string(),
            ));
        }
        offset = offset.saturating_add(read as u64);
        let (_, rest) = payload.split_at_mut(read);
        payload = rest;
    }
    Ok(())
}

impl<'a> EncodedExtentStoreRecord<'a> {
    fn write_granularity(&self) -> u64 {
        if self.sector_writes {
            EXTENT_STORE_WRITE_SECTOR_BYTES
        } else {
            EXTENT_STORE_ALIGNMENT
        }
    }

    /// Bytes the write actually puts on the device.
    fn written_len(&self) -> usize {
        if self.sector_writes {
            self.header_len + self.payload_written_len
        } else {
            self.record_len as usize
        }
    }

    fn header_window(&self) -> &[u8] {
        &self.prefix[..self.header_len]
    }

    fn tail_padding(&self) -> &[u8] {
        let pad = if self.sector_writes {
            self.payload_written_len
                .saturating_sub(self.value_len as usize)
        } else {
            self.suffix_padding.len()
        };
        &self.suffix_padding[..pad]
    }

    /// Next chunk to submit for a write that already pushed `written` bytes.
    /// Returns `(offset delta from the slot start, chunk length, bytes of the
    /// chunk already written)`.
    fn chunk_at(&self, written: usize) -> Option<(u64, usize, usize)> {
        if !self.sector_writes {
            let total = self.record_len as usize;
            return (written < total).then_some((0, total, written));
        }
        if written < self.header_len {
            return Some((0, self.header_len, written));
        }
        let payload_written = written - self.header_len;
        (payload_written < self.payload_written_len).then_some((
            self.value_offset,
            self.payload_written_len,
            payload_written,
        ))
    }

    fn chunk_iovecs(&self, delta: u64, skip: usize) -> Vec<libc::iovec> {
        if !self.sector_writes {
            return self.iovecs_from(skip);
        }
        let mut remaining_skip = skip;
        let mut iovecs = Vec::with_capacity(2 + self.payload.slice_count());
        if delta == 0 {
            push_iovec_after_skip(
                &mut iovecs,
                &self.prefix[..self.header_len],
                &mut remaining_skip,
            );
        } else {
            self.payload
                .push_iovecs_after_skip(&mut iovecs, &mut remaining_skip);
            push_iovec_after_skip(&mut iovecs, self.tail_padding(), &mut remaining_skip);
        }
        iovecs
    }

    fn iovecs_from(&self, written: usize) -> Vec<libc::iovec> {
        let mut remaining_skip = written;
        let mut iovecs = Vec::with_capacity(2 + self.payload.slice_count());
        push_iovec_after_skip(&mut iovecs, &self.prefix, &mut remaining_skip);
        self.payload
            .push_iovecs_after_skip(&mut iovecs, &mut remaining_skip);
        push_iovec_after_skip(&mut iovecs, &self.suffix_padding, &mut remaining_skip);
        iovecs
    }
}

impl<'a> EncodedExtentStorePayload<'a> {
    fn slice_count(&self) -> usize {
        match self {
            Self::Borrowed(_) => 1,
            Self::BorrowedSlices(slices) => slices.len(),
        }
    }

    fn io_compatible(&self, granularity: u64) -> bool {
        match self {
            Self::Borrowed(payload) => write_iovec_compatible(payload, granularity),
            Self::BorrowedSlices(payloads) => payloads
                .iter()
                .all(|payload| write_iovec_compatible(payload, granularity)),
        }
    }

    fn direct_io_compatible(&self) -> bool {
        match self {
            Self::Borrowed(payload) => direct_iovec_compatible(payload),
            Self::BorrowedSlices(payloads) => payloads
                .iter()
                .all(|payload| direct_iovec_compatible(payload)),
        }
    }

    fn copy_into(&self, destination: &mut [u8]) -> Result<()> {
        let mut offset = 0usize;
        match self {
            Self::Borrowed(payload) => {
                if destination.len() != payload.len() {
                    return Err(StoreError::InvalidState(format!(
                        "extent store payload length mismatch: expected {} actual {}",
                        destination.len(),
                        payload.len()
                    )));
                }
                destination.copy_from_slice(payload);
                return Ok(());
            }
            Self::BorrowedSlices(payloads) => {
                for payload in payloads {
                    let end = offset.checked_add(payload.len()).ok_or_else(|| {
                        StoreError::InvalidState("extent store payload length overflow".to_string())
                    })?;
                    if end > destination.len() {
                        return Err(StoreError::InvalidState(
                            "extent store payload exceeds direct scratch".to_string(),
                        ));
                    }
                    destination[offset..end].copy_from_slice(payload);
                    offset = end;
                }
            }
        }
        if offset != destination.len() {
            return Err(StoreError::InvalidState(format!(
                "extent store payload length mismatch: expected {} actual {offset}",
                destination.len()
            )));
        }
        Ok(())
    }

    fn push_iovecs_after_skip(&self, iovecs: &mut Vec<libc::iovec>, remaining_skip: &mut usize) {
        match self {
            Self::Borrowed(payload) => push_iovec_after_skip(iovecs, payload, remaining_skip),
            Self::BorrowedSlices(slices) => {
                for payload in slices {
                    push_iovec_after_skip(iovecs, payload, remaining_skip);
                }
            }
        }
    }
}

struct PackedExtentStoreRecord<'a> {
    record: Result<EncodedExtentStoreRecord<'a>>,
    result_locators: Vec<(usize, ExtentStoreLocator)>,
}

fn encode_packed_extent_store_records<'a>(
    writes: &[ExtentStoreWrite<'a>],
    buffer_pool: &std::sync::Arc<ExtentStoreBufferPool>,
    sector_writes: bool,
) -> Vec<PackedExtentStoreRecord<'a>> {
    let mut records = Vec::new();
    let mut cursor = 0usize;
    while cursor < writes.len() {
        if !packed_extent_store_write_eligible(&writes[cursor]) {
            cursor += 1;
            continue;
        }
        let start = cursor;
        let mut total_value_len = 0u64;
        while cursor < writes.len() && packed_extent_store_write_eligible(&writes[cursor]) {
            let next_len = writes[cursor].payload.len() as u64;
            let entry_count = (cursor - start + 1) as u64;
            let index_len = entry_count.saturating_mul(EXTENT_STORE_PACKED_ENTRY_INDEX_LEN);
            let value_offset = align_up(
                EXTENT_STORE_HEADER_LEN as u64 + index_len,
                EXTENT_STORE_ALIGNMENT,
            );
            let record_len = align_up(
                value_offset + total_value_len + next_len,
                EXTENT_STORE_ALIGNMENT,
            );
            if cursor > start
                && (entry_count > EXTENT_STORE_PACKED_BLOCK_MAX_ENTRIES
                    || record_len > EXTENT_STORE_PACKED_BLOCK_TARGET_BYTES)
            {
                break;
            }
            total_value_len = total_value_len.saturating_add(next_len);
            cursor += 1;
        }
        if cursor - start < 2 {
            continue;
        }
        records.push(encode_packed_extent_store_record(
            writes,
            start,
            cursor,
            buffer_pool,
            sector_writes,
        ));
    }
    records
}

fn packed_extent_store_write_eligible(write: &ExtentStoreWrite<'_>) -> bool {
    !write.payload.is_empty()
        && write.payload.len() as u64 <= EXTENT_STORE_PACKED_BLOCK_MAX_PAYLOAD_BYTES
}

fn encode_packed_extent_store_record<'a>(
    writes: &[ExtentStoreWrite<'a>],
    start: usize,
    end: usize,
    buffer_pool: &std::sync::Arc<ExtentStoreBufferPool>,
    sector_writes: bool,
) -> PackedExtentStoreRecord<'a> {
    let entry_count = (end - start) as u32;
    let index_len = entry_count as u64 * EXTENT_STORE_PACKED_ENTRY_INDEX_LEN;
    let value_offset = align_up(
        EXTENT_STORE_HEADER_LEN as u64 + index_len,
        EXTENT_STORE_ALIGNMENT,
    );
    let value_len = writes[start..end]
        .iter()
        .map(|write| write.payload.len() as u64)
        .sum::<u64>();
    let record_len = align_up(value_offset + value_len, EXTENT_STORE_ALIGNMENT);
    let mut result_locators = Vec::with_capacity(entry_count as usize);
    let record = (|| {
        if record_len > usize::MAX as u64 {
            return Err(StoreError::InvalidState(format!(
                "extent store packed record length {record_len} exceeds addressable memory"
            )));
        }
        let mut prefix = buffer_pool.lease(value_offset as usize)?;
        prefix[..value_offset as usize].fill(0);
        let mut payload_cursor = 0usize;
        let mut payload_slices = Vec::with_capacity(end - start);
        let mut all_entry_checksums = true;
        for (entry_index, write) in writes[start..end].iter().enumerate() {
            let entry_offset = payload_cursor as u64;
            let entry_len = write.payload.len() as u64;
            let index_offset = EXTENT_STORE_HEADER_LEN
                + entry_index * EXTENT_STORE_PACKED_ENTRY_INDEX_LEN as usize;
            prefix[index_offset..index_offset + 8].copy_from_slice(&entry_offset.to_le_bytes());
            prefix[index_offset + 8..index_offset + 16].copy_from_slice(&entry_len.to_le_bytes());
            let entry_checksum = write.checksum.unwrap_or_else(|| {
                all_entry_checksums = false;
                payload_checksum(write.payload)
            });
            prefix[index_offset + 16..index_offset + 24]
                .copy_from_slice(&entry_checksum.to_le_bytes());
            payload_slices.push(write.payload);
            result_locators.push((
                start + entry_index,
                ExtentStoreLocator {
                    segment_id: 0,
                    offset: 0,
                    record_len,
                    value_offset: value_offset + entry_offset,
                    value_len: entry_len,
                    generation: 0,
                },
            ));
            payload_cursor += write.payload.len();
        }
        let checksum = if all_entry_checksums {
            packed_entry_checksum(&prefix, entry_count as usize)
        } else {
            packed_payload_checksum_from_payloads(&prefix, &payload_slices, entry_count as usize)
        };
        encode_record_header(
            &mut prefix[..EXTENT_STORE_HEADER_LEN],
            EXTENT_STORE_RECORD_KIND_PACKED,
            entry_count as u64,
            value_len,
            checksum,
            value_offset,
            record_len,
        );
        let suffix_len = record_len as usize - value_offset as usize - value_len as usize;
        let suffix_padding = zeroed_extent_store_pool_buffer(buffer_pool, suffix_len)?;
        Ok(EncodedExtentStoreRecord {
            value_offset,
            value_len,
            record_len,
            entry_count,
            prefix,
            payload: EncodedExtentStorePayload::BorrowedSlices(payload_slices),
            suffix_padding,
            sector_writes,
            header_len: extent_store_header_window_len(
                EXTENT_STORE_HEADER_LEN
                    + entry_count as usize * EXTENT_STORE_PACKED_ENTRY_INDEX_LEN as usize,
                value_offset,
                sector_writes,
            ),
            payload_written_len: extent_store_payload_window_len(
                value_len,
                record_len - value_offset,
                sector_writes,
            ),
        })
    })();
    PackedExtentStoreRecord {
        record,
        result_locators,
    }
}

fn packed_entry_checksum(prefix: &[u8], entry_count: usize) -> u64 {
    let index_start = EXTENT_STORE_HEADER_LEN;
    let index_end = index_start + entry_count * EXTENT_STORE_PACKED_ENTRY_INDEX_LEN as usize;
    packed_entry_checksum_from_index(&prefix[index_start..index_end])
}

fn packed_payload_checksum_from_payloads(
    prefix: &[u8],
    payloads: &[&[u8]],
    entry_count: usize,
) -> u64 {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let index_start = EXTENT_STORE_HEADER_LEN;
    for (entry_index, payload) in payloads.iter().enumerate().take(entry_count) {
        let index_offset = index_start + entry_index * EXTENT_STORE_PACKED_ENTRY_INDEX_LEN as usize;
        hasher.update(&prefix[index_offset..index_offset + 16]);
        hasher.update(&payload_checksum(payload).to_le_bytes());
    }
    hasher.digest()
}

fn encode_extent_store_record<'a>(
    logical_locator: &str,
    payload: &'a [u8],
    checksum: Option<u64>,
    buffer_pool: &std::sync::Arc<ExtentStoreBufferPool>,
    sector_writes: bool,
) -> Result<EncodedExtentStoreRecord<'a>> {
    let logical_locator = logical_locator.as_bytes();
    let record_header = ExtentStoreRecordHeader::single(
        logical_locator.len(),
        payload.len() as u64,
        checksum.unwrap_or_else(|| payload_checksum(payload)),
        EXTENT_STORE_ALIGNMENT,
    )?;
    let value_offset = record_header.value_offset;
    let value_len = record_header.value_len;
    let record_len = record_header.record_len;
    if record_len > usize::MAX as u64 {
        return Err(StoreError::InvalidState(format!(
            "extent store record length {record_len} exceeds addressable memory"
        )));
    }
    let value_offset_usize = value_offset as usize;
    let mut prefix = buffer_pool.lease(value_offset_usize)?;
    prefix[..value_offset_usize].fill(0);
    record_header.encode_into(&mut prefix[..EXTENT_STORE_HEADER_LEN]);
    let key_start = EXTENT_STORE_HEADER_LEN;
    let key_end = key_start + logical_locator.len();
    prefix[key_start..key_end].copy_from_slice(logical_locator);
    let suffix_len = record_len as usize - value_offset_usize - payload.len();
    Ok(EncodedExtentStoreRecord {
        value_offset,
        value_len,
        record_len,
        entry_count: 1,
        prefix,
        payload: EncodedExtentStorePayload::Borrowed(payload),
        suffix_padding: zeroed_extent_store_pool_buffer(buffer_pool, suffix_len)?,
        sector_writes,
        header_len: extent_store_header_window_len(
            EXTENT_STORE_HEADER_LEN + logical_locator.len(),
            value_offset,
            sector_writes,
        ),
        payload_written_len: extent_store_payload_window_len(
            value_len,
            record_len - value_offset,
            sector_writes,
        ),
    })
}

fn extent_store_write_granularity(sector_writes: bool) -> u64 {
    if sector_writes {
        EXTENT_STORE_WRITE_SECTOR_BYTES
    } else {
        EXTENT_STORE_ALIGNMENT
    }
}

fn extent_store_header_window_len(
    header_used: usize,
    value_offset: u64,
    sector_writes: bool,
) -> usize {
    let granularity = extent_store_write_granularity(sector_writes) as usize;
    let rounded = header_used.div_ceil(granularity) * granularity;
    rounded.min(value_offset as usize)
}

fn extent_store_payload_window_len(value_len: u64, capacity: u64, sector_writes: bool) -> usize {
    align_up(value_len, extent_store_write_granularity(sector_writes)).min(capacity) as usize
}

/// Probes whether the segment filesystem accepts O_DIRECT I/O at device-sector
/// granularity. Slots stay alignment-sized either way; the probe only decides
/// whether the padding around the header and the payload can stay unwritten.
fn extent_store_sector_writes_supported(segments_dir: &ExtentStorePath) -> bool {
    if env_u64("MC_STORE_RS_EXTENT_SECTOR_WRITES", 1) == 0 {
        return false;
    }
    let probe = segments_dir.join(".sector-write-probe");
    let Ok(file) = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(libc::O_DIRECT)
        .open(&probe)
    else {
        return false;
    };
    let supported = AlignedExtentStoreBuffer::zeroed(EXTENT_STORE_WRITE_SECTOR_BYTES as usize)
        .map(|buffer| {
            file.write_at(&buffer[..], 0)
                .map(|written| written == EXTENT_STORE_WRITE_SECTOR_BYTES as usize)
                .unwrap_or(false)
        })
        .unwrap_or(false);
    let _ = std::fs::remove_file(&probe);
    supported
}

fn zeroed_extent_store_pool_buffer(
    buffer_pool: &std::sync::Arc<ExtentStoreBufferPool>,
    len: usize,
) -> Result<ExtentStoreBufferLease> {
    let mut buffer = buffer_pool.lease(len)?;
    buffer[..len].fill(0);
    Ok(buffer)
}

fn push_iovec_after_skip(iovecs: &mut Vec<libc::iovec>, buffer: &[u8], remaining_skip: &mut usize) {
    if buffer.is_empty() {
        return;
    }
    if *remaining_skip >= buffer.len() {
        *remaining_skip -= buffer.len();
        return;
    }
    let start = *remaining_skip;
    *remaining_skip = 0;
    iovecs.push(libc::iovec {
        iov_base: buffer[start..].as_ptr() as *mut c_void,
        iov_len: buffer.len() - start,
    });
}

#[path = "extent_store_recovery.rs"]
mod extent_store_recovery;
use extent_store_recovery::{
    append_delete_journal_record, ensure_segment_allocated,
    extent_store_pinned_error_allows_owned_fallback, maybe_validate_packed_block_payload,
    open_segment, packed_entry_checksum_from_index, read_packed_block_entries,
    recover_extent_store_segments, remove_extent_store_segment_file, validate_packed_block_buffer,
    validate_pinned_record,
};
#[cfg(test)]
use extent_store_recovery::{
    delete_journal_path, encode_delete_journal_record, round_up_extent_store_allocation,
};

fn encode_record_header(
    header: &mut [u8],
    record_kind: u16,
    key_len: u64,
    value_len: u64,
    checksum: u64,
    value_offset: u64,
    record_len: u64,
) {
    ExtentStoreRecordHeader {
        record_kind,
        key_len,
        value_len,
        checksum,
        value_offset,
        record_len,
    }
    .encode_into(header);
}

fn encode_record_header_without_checksum(
    header: &mut [u8],
    record_kind: u16,
    key_len: u64,
    value_len: u64,
    value_offset: u64,
    record_len: u64,
) {
    encode_record_header(
        header,
        record_kind,
        key_len,
        value_len,
        0,
        value_offset,
        record_len,
    );
}

#[path = "extent_store_cold_backend.rs"]
mod extent_store_cold_backend;
use extent_store_cold_backend::ExtentStorePinnedAccessTracker;
pub(super) use extent_store_cold_backend::ExtentStoreStorageBackend;

fn align_up(value: u64, alignment: u64) -> u64 {
    debug_assert!(alignment.is_power_of_two());
    (value + alignment - 1) & !(alignment - 1)
}

fn align_down(value: u64, alignment: u64) -> u64 {
    debug_assert!(alignment.is_power_of_two());
    value & !(alignment - 1)
}

#[cfg(test)]
#[path = "."]
mod extent_store_engine_tests {
    use super::*;

    struct TestExtentStoreRoot {
        root: ExtentStorePathBuf,
    }

    impl TestExtentStoreRoot {
        fn new(name: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "moon-store-extent-store-{name}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("system clock should be after UNIX epoch")
                    .as_nanos()
            ));
            std::fs::create_dir_all(&root).expect("test extent store root should be created");
            Self { root }
        }

        fn path(&self) -> &ExtentStorePath {
            &self.root
        }
    }

    impl Drop for TestExtentStoreRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn test_extent_store_root(name: &str) -> TestExtentStoreRoot {
        TestExtentStoreRoot::new(name)
    }

    #[test]
    fn extent_store_default_open_does_not_preallocate_segment() {
        let root = test_extent_store_root("default-no-preallocate");
        let engine = ExtentStoreEngine::new(root.path()).expect("extent store should start");
        let locator = engine
            .put("logical/default-no-preallocate", b"payload")
            .expect("extent store write should succeed");
        drop(engine);

        let segment_id = ExtentStoreLocator::decode(&locator)
            .expect("locator should decode")
            .segment_id;
        let segment_path = root
            .path()
            .join("segments")
            .join(format!("{segment_id:016x}.seg"));
        let metadata = std::fs::metadata(&segment_path).expect("active segment should exist");
        assert!(metadata.len() < 1024 * 1024);
        assert!(
            std::os::unix::fs::MetadataExt::blocks(&metadata) * 512 < 1024 * 1024,
            "default extent store open unexpectedly allocated {} bytes",
            std::os::unix::fs::MetadataExt::blocks(&metadata) * 512
        );
    }

    #[test]
    fn extent_store_preallocation_expands_on_demand() {
        let root = test_extent_store_root("preallocate-on-demand");
        let segment_size = EXTENT_STORE_ALIGNMENT * 8;
        std::fs::create_dir_all(root.path().join("segments"))
            .expect("segments directory should be created");
        let mut segment = open_segment(root.path(), 1, segment_size).expect("segment should open");
        assert_eq!(
            std::fs::metadata(&segment.path)
                .expect("segment file should exist")
                .len(),
            0
        );

        ensure_segment_allocated(&mut segment, EXTENT_STORE_ALIGNMENT + 1, segment_size, true)
            .expect("segment should expand");

        assert_eq!(segment.allocated_len, segment_size);
        assert_eq!(
            std::fs::metadata(&segment.path)
                .expect("expanded segment file should exist")
                .len(),
            segment_size
        );
    }

    #[test]
    fn extent_store_allocation_rounds_to_growth_chunk() {
        assert_eq!(
            round_up_extent_store_allocation(
                EXTENT_STORE_ALIGNMENT,
                DEFAULT_EXTENT_STORE_SEGMENT_SIZE
            )
            .expect("allocation should round"),
            DEFAULT_EXTENT_STORE_EXPANSION_CHUNK_BYTES
        );
        assert_eq!(
            round_up_extent_store_allocation(
                DEFAULT_EXTENT_STORE_EXPANSION_CHUNK_BYTES + 1,
                DEFAULT_EXTENT_STORE_SEGMENT_SIZE
            )
            .expect("allocation should round"),
            DEFAULT_EXTENT_STORE_EXPANSION_CHUNK_BYTES * 2
        );
    }

    mod extent_store_io_worker_tests;
    mod extent_store_recovery_tests;

    #[test]
    fn disabled_fixed_buffer_registry_still_unbinds_existing_slot() {
        let Ok(mut ring) = IoUring::new(8) else {
            return;
        };
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let Ok(mut registry) = ExtentStoreFixedBufferRegistry::new(&mut ring, counters) else {
            return;
        };
        let buffer = AlignedExtentStoreBuffer::uninitialized(EXTENT_STORE_ALIGNMENT as usize)
            .expect("fixed buffer should allocate");
        let Some(slot) = registry.register(&mut ring, buffer.ptr, buffer.len) else {
            return;
        };

        registry.disabled = true;
        assert!(registry.release(&mut ring, slot, buffer));
        assert!(registry.retired_buffers.is_empty());
        registry.unregister(&ring);
    }

    #[test]
    fn extent_store_pinned_read_requires_policy_enable() {
        let root = test_extent_store_root("pinned-disabled");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("extent store should start");
        engine.pinned_read_policy.enabled = false;
        let payload = vec![3u8; 128 * 1024];
        let locator = engine
            .put("logical/pinned-disabled", &payload)
            .expect("extent store write should succeed");

        let disabled_result = engine.get_pinned(&locator, payload.len() as u64);
        assert!(disabled_result
            .as_ref()
            .err()
            .expect("disabled pinned read should not return borrowed payload")
            .to_string()
            .contains("not submitted"));
        assert_eq!(engine.io_stats().pinned_fallback_disabled_ops, 1);

        engine.pinned_read_policy.enabled = true;
        let pinned = engine
            .get_pinned(&locator, payload.len() as u64)
            .expect("enabled pinned read should succeed")
            .expect("pinned payload should exist");
        assert_eq!(pinned.as_slice(), payload.as_slice());
        let stats = engine.io_stats();
        assert_eq!(stats.pinned_read_ops, 1);
        assert_eq!(stats.pinned_read_bytes, payload.len() as u64);
    }

    #[test]
    fn extent_store_pinned_payload_survives_delete_and_unlink() {
        let root = test_extent_store_root("pinned-lifetime");
        let segment_size = EXTENT_STORE_ALIGNMENT * 2;
        let mut engine = ExtentStoreEngine::new_with_segment_size(root.path(), segment_size)
            .expect("extent store should start");
        engine.pinned_read_policy.enabled = true;
        engine.pinned_read_policy.min_value_bytes = 1;
        let first_payload = vec![5u8; EXTENT_STORE_ALIGNMENT as usize];
        let second_payload = vec![7u8; EXTENT_STORE_ALIGNMENT as usize];
        let first_locator = engine
            .put("logical/pinned-first", &first_payload)
            .expect("first write should succeed");
        let second_locator = engine
            .put("logical/pinned-second", &second_payload)
            .expect("second write should succeed");
        let first_segment = ExtentStoreLocator::decode(&first_locator)
            .expect("first locator should decode")
            .segment_id;
        let second_segment = ExtentStoreLocator::decode(&second_locator)
            .expect("second locator should decode")
            .segment_id;
        assert!(second_segment > first_segment);
        let first_segment_path = root
            .path()
            .join("segments")
            .join(format!("{first_segment:016x}.seg"));

        let pinned = engine
            .get_pinned(&first_locator, first_payload.len() as u64)
            .expect("pinned read should succeed")
            .expect("pinned payload should exist");
        assert_eq!(engine.io_stats().pinned_payload_active_refs, 1);
        assert!(engine
            .delete(&first_locator)
            .expect("delete should succeed"));
        assert!(!first_segment_path.exists());
        assert_eq!(pinned.as_slice(), first_payload.as_slice());
        assert_eq!(engine.io_stats().pinned_payload_active_refs, 1);
        drop(pinned);
        assert_eq!(engine.io_stats().pinned_payload_active_refs, 0);
    }

    #[test]
    fn extent_store_pinned_quota_falls_back_without_mapping() {
        let root = test_extent_store_root("pinned-quota");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("extent store should start");
        engine.pinned_read_policy.enabled = true;
        engine.pinned_read_policy.max_mmap_bytes = 1;
        let payload = vec![9u8; 128 * 1024];
        let locator = engine
            .put("logical/pinned-quota", &payload)
            .expect("extent store write should succeed");

        let quota_result = engine.get_pinned(&locator, payload.len() as u64);
        let error = quota_result
            .as_ref()
            .err()
            .expect("quota should prevent pinned read");
        assert!(matches!(error, StoreError::QuotaExceeded { .. }));
        let stats = engine.io_stats();
        assert_eq!(stats.pinned_fallback_quota_exceeded_ops, 1);
        assert_eq!(stats.mmap_active_segments, 0);
        assert_eq!(stats.pinned_read_ops, 0);
    }

    #[test]
    fn extent_store_kvcache_batch_exercises_io_paths() {
        let root = test_extent_store_root("kvcache-io-paths");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 512)
                .expect("extent store should start");
        let payloads = kvcache_payloads();
        let writes = payloads
            .iter()
            .map(|case| ExtentStoreWrite {
                logical_locator: case.key.as_str(),
                payload: case.payload.as_slice(),
                checksum: None,
            })
            .collect::<Vec<_>>();

        let before_write = engine.io_stats();
        let locators = engine
            .put_batch(&writes)
            .into_iter()
            .map(|result| result.expect("kvcache batch write should succeed"))
            .collect::<Vec<_>>();
        let write_stats = engine.io_stats().delta_since(before_write);
        assert!(
            write_stats.direct_write_ops > 0
                || write_stats.direct_scratch_write_ops > 0
                || write_stats.buffered_write_ops > 0
        );
        assert!(
            write_stats.write_fixed_ops > 0
                || write_stats.raw_fd_fallback_ops > 0
                || write_stats.buffered_write_ops > 0
        );

        let mut buffers = payloads
            .iter()
            .enumerate()
            .map(|(index, case)| kvcache_read_buffer(index, case.payload.len()))
            .collect::<Vec<_>>();
        let mut reads = locators
            .iter()
            .zip(payloads.iter())
            .zip(buffers.iter_mut())
            .map(|((locator, case), buffer)| ExtentStoreRead {
                locator,
                expected_len: case.payload.len() as u64,
                dst: buffer.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        let before_read = engine.io_stats();
        let results = engine.get_batch_into(&mut reads);
        let read_stats = engine.io_stats().delta_since(before_read);
        for (result, case) in results.into_iter().zip(payloads.iter()) {
            assert_eq!(
                result.expect("kvcache batch read should succeed"),
                Some(case.payload.len())
            );
        }
        for (buffer, case) in buffers.iter().zip(payloads.iter()) {
            assert_eq!(buffer.as_slice(), case.payload.as_slice());
        }
        assert!(
            read_stats.direct_read_ops > 0
                || read_stats.coalesced_read_groups > 0
                || read_stats.buffered_read_ops > 0
        );

        let scratch_payload = aligned_kvcache_payload((EXTENT_STORE_ALIGNMENT * 8) as usize, 37);
        let scratch_locator = engine
            .put(
                "kv/layer-05/block-0005/scratch-read",
                scratch_payload.as_slice(),
            )
            .expect("scratch-read kvcache write should succeed");
        let mut scratch_dst = vec![0u8; scratch_payload.len()];
        let before_scratch_read = engine.io_stats();
        assert_eq!(
            engine
                .get_into(
                    &scratch_locator,
                    scratch_payload.len() as u64,
                    &mut scratch_dst
                )
                .expect("scratch kvcache read should succeed"),
            Some(scratch_payload.len())
        );
        let scratch_read_stats = engine.io_stats().delta_since(before_scratch_read);
        assert_eq!(scratch_dst, scratch_payload.as_slice());
        assert!(
            scratch_read_stats.direct_scratch_read_ops > 0
                || scratch_read_stats.buffered_read_ops > 0
        );
        assert!(scratch_read_stats.read_fixed_ops > 0 || scratch_read_stats.buffered_read_ops > 0);

        let coalesced_payloads = (0..8)
            .map(|index| kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, index as u8 + 51))
            .collect::<Vec<_>>();
        let coalesced_writes = coalesced_payloads
            .iter()
            .enumerate()
            .map(|(index, payload)| ExtentStoreWrite {
                logical_locator: match index {
                    0 => "kv/coalesce/00",
                    1 => "kv/coalesce/01",
                    2 => "kv/coalesce/02",
                    3 => "kv/coalesce/03",
                    4 => "kv/coalesce/04",
                    5 => "kv/coalesce/05",
                    6 => "kv/coalesce/06",
                    _ => "kv/coalesce/07",
                },
                payload: payload.as_slice(),
                checksum: None,
            })
            .collect::<Vec<_>>();
        let coalesced_locators = engine
            .put_batch(&coalesced_writes)
            .into_iter()
            .map(|result| result.expect("coalesced write should succeed"))
            .collect::<Vec<_>>();
        let mut coalesced_buffers = coalesced_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len() + 1])
            .collect::<Vec<_>>();
        let mut coalesced_reads = coalesced_locators
            .iter()
            .zip(coalesced_payloads.iter())
            .zip(coalesced_buffers.iter_mut())
            .map(|((locator, payload), buffer)| ExtentStoreRead {
                locator,
                expected_len: payload.len() as u64,
                dst: buffer.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();
        let before_coalesced_read = engine.io_stats();
        let coalesced_results = engine.get_batch_into(&mut coalesced_reads);
        let coalesced_stats = engine.io_stats().delta_since(before_coalesced_read);
        for (result, payload) in coalesced_results.into_iter().zip(coalesced_payloads.iter()) {
            assert_eq!(
                result.expect("coalesced read should succeed"),
                Some(payload.len())
            );
        }
        for (buffer, payload) in coalesced_buffers.iter().zip(coalesced_payloads.iter()) {
            assert_eq!(&buffer[..payload.len()], payload.as_slice());
        }
        assert!(coalesced_stats.coalesced_read_groups > 0 || coalesced_stats.buffered_read_ops > 0);
        if coalesced_stats.coalesced_read_groups > 0 {
            assert_eq!(
                coalesced_stats.coalesced_logical_reads,
                coalesced_payloads.len() as u64
            );
            assert!(
                coalesced_stats.coalesced_physical_bytes
                    >= coalesced_stats.coalesced_requested_bytes
            );
            assert!(coalesced_stats.read_fixed_ops < coalesced_payloads.len() as u64);
        }

        let packed_payloads = (0..4)
            .map(|index| kvcache_payload(4096, index as u8 + 71))
            .collect::<Vec<_>>();
        let packed_writes = packed_payloads
            .iter()
            .enumerate()
            .map(|(index, payload)| ExtentStoreWrite {
                logical_locator: match index {
                    0 => "kv/packed/00",
                    1 => "kv/packed/01",
                    2 => "kv/packed/02",
                    _ => "kv/packed/03",
                },
                payload: payload.as_slice(),
                checksum: None,
            })
            .collect::<Vec<_>>();
        let packed_locators = engine
            .put_batch(&packed_writes)
            .into_iter()
            .map(|result| result.expect("packed write should succeed"))
            .collect::<Vec<_>>();
        let decoded_packed = packed_locators
            .iter()
            .map(|locator| {
                ExtentStoreLocator::decode(locator).expect("packed locator should decode")
            })
            .collect::<Vec<_>>();
        assert!(decoded_packed
            .iter()
            .all(|locator| locator.block_key() == decoded_packed[0].block_key()));
        let packed_segment_path = root
            .path()
            .join("segments")
            .join(format!("{:016x}.seg", decoded_packed[0].segment_id));
        let packed_file = OpenOptions::new()
            .write(true)
            .open(&packed_segment_path)
            .expect("packed segment should open for corruption");
        let corrupt_offset = decoded_packed[0].offset + decoded_packed[0].value_offset;
        packed_file
            .write_at(&[packed_payloads[0].as_slice()[0] ^ 0xFF], corrupt_offset)
            .expect("packed payload corruption should succeed");
        let mut packed_buffers = packed_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut packed_reads = packed_locators
            .iter()
            .zip(packed_payloads.iter())
            .zip(packed_buffers.iter_mut())
            .map(|((locator, payload), buffer)| ExtentStoreRead {
                locator,
                expected_len: payload.len() as u64,
                dst: buffer.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();
        let packed_results = engine.get_batch_into(&mut packed_reads);
        assert!(packed_results.into_iter().all(|result| result
            .expect_err("corrupt packed read should fail")
            .to_string()
            .contains("checksum mismatch")));

        disable_direct_io(&engine);
        let buffered_payload = kvcache_payload(2049, 41);
        let before_buffered_write = engine.io_stats();
        let buffered_locator = engine
            .put(
                "kv/layer-05/block-0005/buffered",
                buffered_payload.as_slice(),
            )
            .expect("buffered kvcache write should succeed");
        let buffered_write_stats = engine.io_stats().delta_since(before_buffered_write);
        assert!(buffered_write_stats.buffered_write_ops > 0);
        let mut buffered_dst = vec![0u8; buffered_payload.len()];
        assert_eq!(
            engine
                .get_into(
                    &buffered_locator,
                    buffered_payload.len() as u64,
                    &mut buffered_dst
                )
                .expect("buffered kvcache read should succeed"),
            Some(buffered_payload.len())
        );
        assert_eq!(buffered_dst, buffered_payload.as_slice());
    }

    #[cfg(feature = "gds")]
    #[test]
    fn extent_store_gds_lane_reads_eligible_aligned_payload() {
        let root = test_extent_store_root("gds-lane");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("extent store should start");
        engine.local_read_lanes.gds.config = ExtentStoreGdsConfig {
            enabled: true,
            min_read_size: EXTENT_STORE_ALIGNMENT as usize,
            allow_host_destination: true,
        };
        engine.local_read_lanes.gds.driver = Some(ExtentStoreCuFileDriver);
        let payload = aligned_kvcache_payload((EXTENT_STORE_ALIGNMENT * 2) as usize, 53);
        let locator = engine
            .put("kv/gds/aligned", payload.as_slice())
            .expect("GDS candidate write should succeed");
        let mut dst = AlignedExtentStoreBuffer::zeroed(payload.len())
            .expect("aligned GDS destination should allocate");

        let before_read = engine.io_stats();
        assert_eq!(
            engine
                .get_into(&locator, payload.len() as u64, &mut dst)
                .expect("GDS candidate read should succeed"),
            Some(payload.len())
        );
        let read_stats = engine.io_stats().delta_since(before_read);
        assert_eq!(&dst[..payload.len()], payload.as_slice());
        assert!(read_stats.gds_read_ops > 0);
        assert!(read_stats.gds_read_bytes >= payload.len() as u64);
    }

    #[test]
    fn extent_store_backend_kvcache_batch_restart_and_delete() {
        let root = test_extent_store_root("kvcache-backend");
        let payloads = kvcache_payloads();
        let segment_size = 1024 * 1024;
        let materialized = {
            let backend =
                ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
                    .expect("backend should start");
            let cold_backings = payloads
                .iter()
                .map(|case| kvcache_cold_backing(case.key.as_str(), case.payload.as_slice()))
                .collect::<Vec<_>>();
            let writes = cold_backings
                .iter()
                .zip(payloads.iter())
                .map(|(cold_backing, case)| ColdObjectWrite {
                    route: None,
                    cold_backing,
                    payload: case.payload.as_slice(),
                })
                .collect::<Vec<_>>();
            backend
                .put_objects_batch(&writes)
                .into_iter()
                .map(|result| result.expect("backend batch write should succeed"))
                .collect::<Vec<_>>()
        };

        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should restart");
        let mut buffers = payloads
            .iter()
            .map(|case| vec![0u8; case.payload.len()])
            .collect::<Vec<_>>();
        let mut reads = materialized
            .iter()
            .zip(buffers.iter_mut())
            .map(|(cold_backing, buffer)| ColdObjectRead {
                cold_backing,
                dst: buffer,
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();
        let read_results = backend.get_objects_into_batch(&mut reads);
        for (result, case) in read_results.into_iter().zip(payloads.iter()) {
            assert_eq!(
                result.expect("backend batch read should succeed"),
                Some(case.payload.len())
            );
        }
        for (buffer, case) in buffers.iter().zip(payloads.iter()) {
            assert_eq!(buffer, case.payload.as_slice());
        }
        for cold_backing in &materialized {
            assert!(backend
                .delete_object(cold_backing)
                .expect("backend delete should succeed"));
        }
        let stats_after_delete = backend
            .maintenance_stats()
            .expect("backend maintenance stats should load");
        assert_eq!(stats_after_delete.extent_live_bytes, 0);
        for cold_backing in &materialized {
            assert!(!backend
                .delete_object(cold_backing)
                .expect("second backend delete should succeed"));
        }
    }

    fn route_for_materialized(
        key: &str,
        version: u64,
        backing: mooncake_store_core::ColdBackingRoute,
    ) -> ObjectRoute {
        ObjectRoute {
            key: ObjectKey::new(format!("tenant::{key}")),
            namespace: None,
            logical_key: Some(key.to_string()),
            canonical_key: Some(format!("tenant/default/default/{key}")),
            sharing_scope: None,
            qos_tier: None,
            storage_policy: None,
            version: RouteVersion(version),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: Vec::new(),
            cold_backing: Some(backing),
            nof_backing: None,
        }
    }

    #[test]
    fn extent_store_rebuilds_a_missing_manifest_from_the_live_route() {
        let root = test_extent_store_root("rebuild-missing-manifest");
        let segment_size = 1024 * 1024;
        let payload = b"route-without-manifest";
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should start");
        let materialized = backend
            .put_object(&kvcache_cold_backing("rebuild-key", payload), payload)
            .expect("payload write should succeed");
        let mut backing = materialized.clone();
        backing.state = mooncake_store_core::ColdBackingState::Materialized;
        let route = route_for_materialized("rebuild-key", 7, backing);
        let device = legacy_manifest_device(root.path());
        assert!(backend
            .scan_recovered_objects(&device)
            .expect("scan before rebuild should succeed")
            .0
            .is_empty());

        assert_eq!(
            backend
                .rebuild_missing_manifests("kvcache-extent", std::slice::from_ref(&route))
                .expect("rebuild should succeed"),
            1
        );
        assert_eq!(
            backend
                .rebuild_missing_manifests("kvcache-extent", std::slice::from_ref(&route))
                .expect("second rebuild should succeed"),
            0
        );

        let (recovered, clean) = backend
            .scan_recovered_objects(&device)
            .expect("scan after rebuild should succeed");
        assert!(clean);
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].manifest.object_locator,
            route
                .cold_backing
                .as_ref()
                .expect("route backing")
                .object_locator
        );
        assert_eq!(recovered[0].manifest.route_version, RouteVersion(7));
        assert_eq!(recovered[0].manifest.key, route.key);
    }

    #[test]
    fn extent_store_rebuild_does_not_resurrect_a_tombstone_or_invent_a_missing_payload() {
        let root = test_extent_store_root("rebuild-tombstone");
        let segment_size = 1024 * 1024;
        let payload = b"deleted-payload";
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should start");
        let materialized = backend
            .put_object(&kvcache_cold_backing("deleted-key", payload), payload)
            .expect("payload write should succeed");
        let manifest = ColdObjectManifest {
            key: ObjectKey::new("tenant::deleted-key".to_string()),
            namespace: None,
            logical_key: Some("deleted-key".to_string()),
            canonical_key: Some("tenant/default/default/deleted-key".to_string()),
            sharing_scope: None,
            qos_tier: None,
            storage_policy: None,
            route_version: RouteVersion(1),
            cold_tier_id: "kvcache-extent".to_string(),
            object_locator: materialized.object_locator.clone(),
            length: payload.len() as u64,
            checksum: materialized.checksum,
        };
        backend
            .write_manifest(&manifest)
            .expect("manifest should be recorded before delete");
        assert!(backend
            .delete_object(&materialized)
            .expect("delete should succeed"));

        let mut backing = materialized.clone();
        backing.state = mooncake_store_core::ColdBackingState::Materialized;
        let deleted_route = route_for_materialized("deleted-key", 3, backing);
        let mut missing = kvcache_cold_backing("never-written", b"absent");
        missing.state = mooncake_store_core::ColdBackingState::Materialized;
        missing.object_locator = ExtentStoreLocator {
            segment_id: 99,
            offset: 0,
            record_len: 4096,
            value_offset: 64,
            value_len: missing.length,
            generation: 1,
        }
        .encode();
        let missing_route = route_for_materialized("never-written", 1, missing);

        assert_eq!(
            backend
                .rebuild_missing_manifests("kvcache-extent", &[deleted_route, missing_route],)
                .expect("rebuild should succeed"),
            0
        );
        let device = legacy_manifest_device(root.path());
        let (recovered, _) = backend
            .scan_recovered_objects(&device)
            .expect("scan should succeed");
        assert!(recovered.is_empty());
    }

    #[test]
    fn extent_store_recovery_reads_legacy_manifest_until_log_covers_it() {
        let root = test_extent_store_root("legacy-manifest");
        let segment_size = 1024 * 1024;
        let payload = b"legacy-manifest-payload";
        let materialized = {
            let backend =
                ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
                    .expect("backend should start");
            backend
                .put_object(&kvcache_cold_backing("legacy-key", payload), payload)
                .expect("put should succeed")
        };
        let manifest = ColdObjectManifest {
            storage_policy: None,
            key: ObjectKey::new("tenant::legacy-key".to_string()),
            namespace: None,
            logical_key: Some("legacy-key".to_string()),
            canonical_key: Some("tenant/default/default/legacy-key".to_string()),
            sharing_scope: None,
            qos_tier: None,
            route_version: RouteVersion(1),
            cold_tier_id: "kvcache-extent".to_string(),
            object_locator: materialized.object_locator.clone(),
            length: payload.len() as u64,
            checksum: materialized.checksum,
        };
        let encoded = encode_cold_object_manifest(&manifest).expect("manifest should encode");
        let directory = root.path().join("manifests");
        std::fs::create_dir_all(&directory).expect("legacy manifest directory should be created");
        let file_name = format!("{}.bin", encode_backend_component(&manifest.object_locator));
        std::fs::write(directory.join(file_name), encoded)
            .expect("legacy manifest should be written");

        let device = legacy_manifest_device(root.path());
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should restart");
        let (recovered, clean) = backend
            .scan_recovered_objects(&device)
            .expect("legacy manifest should scan");
        assert!(clean);
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].manifest.object_locator,
            materialized.object_locator
        );

        backend
            .delete_object(&materialized)
            .expect("delete should succeed");
        drop(backend);
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should restart after delete");
        let (recovered, clean) = backend
            .scan_recovered_objects(&device)
            .expect("scan after delete should succeed");
        assert!(clean);
        assert!(recovered.is_empty());
    }

    #[test]
    fn extent_store_manifest_tombstone_keeps_payload_until_delete() {
        let root = test_extent_store_root("tombstone-before-payload");
        let segment_size = 1024 * 1024;
        let payload = b"tombstone-before-payload";
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should start");
        let materialized = backend
            .put_object(&kvcache_cold_backing("order-key", payload), payload)
            .expect("put should succeed");
        let device = legacy_manifest_device(root.path());
        backend
            .write_manifest(&extent_manifest(
                "order-key",
                &materialized,
                payload.len() as u64,
            ))
            .expect("manifest should be written");
        backend
            .remove_manifest(&materialized.object_locator)
            .expect("tombstone should be durable");
        assert_eq!(
            backend
                .engine
                .get(&materialized.object_locator, payload.len() as u64)
                .expect("payload read should succeed")
                .expect("payload should remain"),
            payload
        );
        assert!(backend
            .manifest_log
            .scan(&device.cold_tier_id)
            .expect("manifest scan should succeed")
            .is_empty());
        assert!(backend
            .engine
            .delete(&materialized.object_locator)
            .expect("payload delete should succeed"));
        assert!(backend
            .engine
            .get(&materialized.object_locator, payload.len() as u64)
            .is_err());
    }

    #[test]
    fn extent_store_delete_object_tombstones_manifest_and_frees_payload() {
        let root = test_extent_store_root("delete-object-order");
        let segment_size = 1024 * 1024;
        let payload = b"delete-object-order";
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should start");
        let materialized = backend
            .put_object(&kvcache_cold_backing("delete-key", payload), payload)
            .expect("put should succeed");
        let device = legacy_manifest_device(root.path());
        backend
            .write_manifest(&extent_manifest(
                "delete-key",
                &materialized,
                payload.len() as u64,
            ))
            .expect("manifest should be written");
        assert!(backend
            .delete_object(&materialized)
            .expect("delete should succeed"));
        assert!(backend
            .engine
            .get(&materialized.object_locator, payload.len() as u64)
            .is_err());
        assert!(backend
            .manifest_log
            .scan(&device.cold_tier_id)
            .expect("manifest scan should succeed")
            .is_empty());
    }

    #[test]
    fn extent_store_delete_object_keeps_payload_when_manifest_tombstone_fails() {
        let root = test_extent_store_root("tombstone-write-failure");
        let segment_size = 1024 * 1024;
        let payload = b"tombstone-write-failure";
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should start");
        let materialized = backend
            .put_object(&kvcache_cold_backing("failure-key", payload), payload)
            .expect("put should succeed");
        let device = legacy_manifest_device(root.path());
        backend
            .write_manifest(&extent_manifest(
                "failure-key",
                &materialized,
                payload.len() as u64,
            ))
            .expect("manifest should be written");
        let locator = ExtentStoreLocator::decode(&materialized.object_locator)
            .expect("locator should decode");
        let live_before = backend
            .maintenance_stats()
            .expect("maintenance stats should load")
            .extent_live_bytes;

        backend.manifest_log.fail_next_append();
        backend
            .delete_object(&materialized)
            .expect_err("delete must fail when the manifest tombstone is not persisted");

        assert_eq!(
            backend
                .engine
                .get(&materialized.object_locator, payload.len() as u64)
                .expect("payload read should succeed")
                .expect("payload should remain after a failed tombstone"),
            payload
        );
        assert_eq!(
            backend
                .maintenance_stats()
                .expect("maintenance stats should load")
                .extent_live_bytes,
            live_before
        );
        {
            let inner = backend.engine.inner.lock();
            assert!(
                !inner
                    .free_extents
                    .exact_offsets_by_len
                    .get(&locator.record_len)
                    .is_some_and(|offsets| offsets.contains(&(locator.segment_id, locator.offset))),
                "a failed tombstone must not return the extent to the free list"
            );
        }
        assert_eq!(
            backend
                .manifest_log
                .scan(&device.cold_tier_id)
                .expect("manifest scan should succeed")
                .len(),
            1,
            "the live manifest should remain after a failed tombstone"
        );

        assert!(backend
            .delete_object(&materialized)
            .expect("retry after the tombstone failure should succeed"));
        assert!(backend
            .engine
            .get(&materialized.object_locator, payload.len() as u64)
            .is_err());
        assert!(backend
            .manifest_log
            .scan(&device.cold_tier_id)
            .expect("manifest scan should succeed")
            .is_empty());
        assert_eq!(
            backend
                .maintenance_stats()
                .expect("maintenance stats should load")
                .extent_live_bytes,
            0
        );
        {
            let inner = backend.engine.inner.lock();
            assert!(
                inner
                    .free_extents
                    .exact_offsets_by_len
                    .get(&locator.record_len)
                    .is_some_and(|offsets| offsets.contains(&(locator.segment_id, locator.offset))),
                "a successful retry should return the extent to the free list"
            );
        }

        let reused = backend
            .put_object(&kvcache_cold_backing("reused-key", payload), payload)
            .expect("put after delete should reuse the freed extent");
        let reused_locator = ExtentStoreLocator::decode(&reused.object_locator)
            .expect("reused locator should decode");
        assert_eq!(reused_locator.segment_id, locator.segment_id);
        assert_eq!(reused_locator.offset, locator.offset);
        assert_eq!(reused_locator.record_len, locator.record_len);
        assert_ne!(reused_locator.generation, locator.generation);
    }

    #[test]
    fn extent_store_startup_tombstones_manifest_for_journaled_payload() {
        let root = test_extent_store_root("startup-stale-manifest");
        let segment_size = 1024 * 1024;
        let payload = b"startup-stale-manifest";
        let materialized = {
            let backend =
                ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
                    .expect("backend should start");
            let materialized = backend
                .put_object(&kvcache_cold_backing("stale-key", payload), payload)
                .expect("put should succeed");
            backend
                .write_manifest(&extent_manifest(
                    "stale-key",
                    &materialized,
                    payload.len() as u64,
                ))
                .expect("manifest should be written");
            assert!(backend
                .engine
                .delete(&materialized.object_locator)
                .expect("payload delete should succeed"));
            materialized
        };
        let device = legacy_manifest_device(root.path());
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should restart");
        let (recovered, clean) = backend
            .scan_recovered_objects(&device)
            .expect("startup scan should succeed");
        assert!(clean);
        assert!(recovered.is_empty());
        assert!(backend
            .manifest_log
            .scan(&device.cold_tier_id)
            .expect("manifest scan should succeed")
            .iter()
            .all(|manifest| manifest.object_locator != materialized.object_locator));
        drop(backend);
        let backend = ExtentStoreStorageBackend::new_with_segment_size(root.path(), segment_size)
            .expect("backend should restart after repair");
        assert!(backend
            .manifest_log
            .scan(&device.cold_tier_id)
            .expect("repaired manifest scan should succeed")
            .iter()
            .all(|manifest| manifest.object_locator != materialized.object_locator));
        let (recovered, clean) = backend
            .scan_recovered_objects(&device)
            .expect("second startup scan should succeed");
        assert!(clean);
        assert!(recovered.is_empty());
    }

    fn extent_manifest(
        key: &str,
        materialized: &mooncake_store_core::ColdBackingRoute,
        length: u64,
    ) -> ColdObjectManifest {
        ColdObjectManifest {
            key: ObjectKey::new(format!("tenant::{key}")),
            namespace: None,
            logical_key: Some(key.to_string()),
            canonical_key: Some(format!("tenant/default/default/{key}")),
            sharing_scope: None,
            qos_tier: None,
            storage_policy: None,
            route_version: RouteVersion(1),
            cold_tier_id: "kvcache-extent".to_string(),
            object_locator: materialized.object_locator.clone(),
            length,
            checksum: materialized.checksum,
        }
    }

    fn legacy_manifest_device(root: &std::path::Path) -> ResolvedColdTierTarget {
        ResolvedColdTierTarget {
            cold_tier_id: "kvcache-extent".to_string(),
            kind: ColdTierKind::Ssd,
            target: mooncake_store_core::ColdTierTargetSpec::Directory {
                path: root.display().to_string(),
            },
            root_dir: root.to_path_buf(),
            ssd_engine: ColdTierSsdEngine::ExtentStore,
            capacity_override_bytes: None,
            tags: Vec::new(),
        }
    }

    struct KvcachePayloadCase {
        key: String,
        payload: KvcachePayload,
    }

    enum KvcachePayload {
        Vec(Vec<u8>),
        Aligned(AlignedExtentStoreBuffer),
    }

    impl KvcachePayload {
        fn as_slice(&self) -> &[u8] {
            match self {
                Self::Vec(payload) => payload,
                Self::Aligned(payload) => payload,
            }
        }

        fn as_mut_slice(&mut self) -> &mut [u8] {
            match self {
                Self::Vec(payload) => payload,
                Self::Aligned(payload) => payload,
            }
        }

        fn len(&self) -> usize {
            self.as_slice().len()
        }
    }

    fn kvcache_payloads() -> Vec<KvcachePayloadCase> {
        vec![
            KvcachePayloadCase {
                key: "kv/layer-00/block-0000/aligned-small".to_string(),
                payload: aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 11),
            },
            KvcachePayloadCase {
                key: "kv/layer-01/block-0001/unaligned-small".to_string(),
                payload: kvcache_payload(1536, 17),
            },
            KvcachePayloadCase {
                key: "kv/layer-02/block-0002/aligned-large".to_string(),
                payload: aligned_kvcache_payload((EXTENT_STORE_ALIGNMENT * 2) as usize, 23),
            },
            KvcachePayloadCase {
                key: "kv/layer-03/block-0003/unaligned-large".to_string(),
                payload: kvcache_payload(EXTENT_STORE_ALIGNMENT as usize + 777, 29),
            },
            KvcachePayloadCase {
                key: "kv/layer-04/block-0004/tiny".to_string(),
                payload: kvcache_payload(97, 31),
            },
            KvcachePayloadCase {
                key: "kv/layer-05/block-0005/aligned-bulk".to_string(),
                payload: aligned_kvcache_payload((EXTENT_STORE_ALIGNMENT * 8) as usize, 33),
            },
        ]
    }

    fn aligned_kvcache_payload(len: usize, seed: u8) -> KvcachePayload {
        let mut payload =
            AlignedExtentStoreBuffer::zeroed(len).expect("aligned kvcache payload should allocate");
        fill_kvcache_payload(&mut payload, seed);
        KvcachePayload::Aligned(payload)
    }

    fn kvcache_payload(len: usize, seed: u8) -> KvcachePayload {
        let mut payload = vec![0u8; len];
        fill_kvcache_payload(&mut payload, seed);
        KvcachePayload::Vec(payload)
    }

    fn kvcache_read_buffer(index: usize, len: usize) -> KvcachePayload {
        if index.is_multiple_of(2) {
            KvcachePayload::Aligned(
                AlignedExtentStoreBuffer::zeroed(len)
                    .expect("aligned kvcache read buffer should allocate"),
            )
        } else {
            KvcachePayload::Vec(vec![0u8; len])
        }
    }

    fn disable_direct_io(engine: &ExtentStoreEngine) {
        let mut inner = engine.inner.lock();
        for segment in inner.segments.values_mut() {
            segment.direct_file = None;
        }
    }

    fn fill_kvcache_payload(payload: &mut [u8], seed: u8) {
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte = seed
                .wrapping_add((index / 128) as u8)
                .wrapping_add(index as u8);
        }
    }

    fn kvcache_cold_backing(
        logical_locator: &str,
        payload: &[u8],
    ) -> mooncake_store_core::ColdBackingRoute {
        mooncake_store_core::ColdBackingRoute {
            owner: ClientRuntimeId::new("kvcache-extent-test", ClientEpoch(1)),
            cold_tier_id: "kvcache-extent".to_string(),
            object_locator: logical_locator.to_string(),
            length: payload.len() as u64,
            checksum: Some(payload_checksum(payload)),
            state: mooncake_store_core::ColdBackingState::PendingOffload,
            replicas: Vec::new(),
        }
    }

    // --- Locator encode/decode tests ---

    #[test]
    fn locator_encode_decode_roundtrip() {
        let locator = ExtentStoreLocator {
            segment_id: 42,
            offset: 4096,
            record_len: 8192,
            value_offset: 128,
            value_len: 7000,
            generation: 1,
        };
        let encoded = locator.encode();
        assert!(encoded.starts_with(EXTENT_STORE_LOCATOR_PREFIX));
        let decoded = ExtentStoreLocator::decode(&encoded).expect("decode should succeed");
        assert_eq!(decoded, locator);
    }

    #[test]
    fn locator_decode_rejects_wrong_prefix() {
        let result = ExtentStoreLocator::decode("wrong-prefix:1:2:3:4:5:6");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("prefix"));
    }

    #[test]
    fn locator_decode_rejects_missing_fields() {
        let result = ExtentStoreLocator::decode("extent-store-v1:1:2:3");
        assert!(result.is_err());
    }

    #[test]
    fn locator_decode_rejects_extra_fields() {
        let result = ExtentStoreLocator::decode("extent-store-v1:1:2:3:4:5:6:7");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too many"));
    }

    #[test]
    fn locator_decode_rejects_invalid_hex() {
        let result = ExtentStoreLocator::decode("extent-store-v1:zz:2:3:4:5:6");
        assert!(result.is_err());
    }

    #[test]
    fn locator_block_key_groups_same_record() {
        let a = ExtentStoreLocator {
            segment_id: 1,
            offset: 4096,
            record_len: 8192,
            value_offset: 64,
            value_len: 100,
            generation: 1,
        };
        let b = ExtentStoreLocator {
            segment_id: 1,
            offset: 4096,
            record_len: 8192,
            value_offset: 128,
            value_len: 200,
            generation: 2,
        };
        assert_eq!(a.block_key(), b.block_key());
    }

    #[test]
    fn locator_block_key_distinguishes_different_records() {
        let a = ExtentStoreLocator {
            segment_id: 1,
            offset: 4096,
            record_len: 8192,
            value_offset: 64,
            value_len: 100,
            generation: 1,
        };
        let b = ExtentStoreLocator {
            segment_id: 1,
            offset: 8192,
            record_len: 8192,
            value_offset: 64,
            value_len: 100,
            generation: 1,
        };
        assert_ne!(a.block_key(), b.block_key());
    }

    #[test]
    fn is_extent_store_locator_accepts_valid() {
        let locator = ExtentStoreLocator {
            segment_id: 1,
            offset: 0,
            record_len: 4096,
            value_offset: 64,
            value_len: 10,
            generation: 0,
        };
        assert!(ExtentStoreEngine::is_extent_store_locator(
            &locator.encode()
        ));
    }

    #[test]
    fn is_extent_store_locator_rejects_other_strings() {
        assert!(!ExtentStoreEngine::is_extent_store_locator(
            "some/path/object"
        ));
        assert!(!ExtentStoreEngine::is_extent_store_locator(""));
        assert!(!ExtentStoreEngine::is_extent_store_locator(
            "extent-store-v1"
        ));
        assert!(!ExtentStoreEngine::is_extent_store_locator(
            "extent-store-v1/bad"
        ));
    }

    // --- Alignment helpers ---

    #[test]
    fn align_up_rounds_to_boundary() {
        assert_eq!(align_up(0, 4096), 0);
        assert_eq!(align_up(1, 4096), 4096);
        assert_eq!(align_up(4095, 4096), 4096);
        assert_eq!(align_up(4096, 4096), 4096);
        assert_eq!(align_up(4097, 4096), 8192);
    }

    #[test]
    fn align_down_rounds_to_boundary() {
        assert_eq!(align_down(0, 4096), 0);
        assert_eq!(align_down(1, 4096), 0);
        assert_eq!(align_down(4095, 4096), 0);
        assert_eq!(align_down(4096, 4096), 4096);
        assert_eq!(align_down(8191, 4096), 4096);
        assert_eq!(align_down(8192, 4096), 8192);
    }

    #[test]
    fn is_aligned_u64_checks_alignment() {
        assert!(is_aligned_u64(0));
        assert!(is_aligned_u64(4096));
        assert!(is_aligned_u64(8192));
        assert!(!is_aligned_u64(1));
        assert!(!is_aligned_u64(4097));
    }

    #[test]
    fn is_aligned_usize_checks_alignment() {
        assert!(is_aligned_usize(0));
        assert!(is_aligned_usize(4096));
        assert!(!is_aligned_usize(1));
        assert!(!is_aligned_usize(100));
    }

    #[test]
    fn free_extent_reuse_skips_legacy_unaligned_offsets() {
        let mut free = ExtentStoreFreeExtents::default();
        free.insert_exact(1, 17, EXTENT_STORE_ALIGNMENT);
        free.insert_exact(2, EXTENT_STORE_ALIGNMENT, EXTENT_STORE_ALIGNMENT);

        assert_eq!(
            free.take_exact_aligned(EXTENT_STORE_ALIGNMENT),
            Some((2, EXTENT_STORE_ALIGNMENT))
        );
        assert_eq!(free.take_exact_aligned(EXTENT_STORE_ALIGNMENT), None);
    }

    // --- Record header encoding ---

    #[test]
    fn encode_record_header_writes_magic_and_fields() {
        let mut header = [0u8; EXTENT_STORE_HEADER_LEN];
        encode_record_header(
            &mut header,
            EXTENT_STORE_RECORD_KIND_SINGLE,
            10,         // key_len
            100,        // value_len
            0xdeadbeef, // checksum
            128,        // value_offset
            4096,       // record_len
        );
        let magic = u32::from_le_bytes(header[0..4].try_into().unwrap());
        assert_eq!(magic, EXTENT_STORE_MAGIC);
        let header_len = u16::from_le_bytes(header[4..6].try_into().unwrap());
        assert_eq!(header_len, EXTENT_STORE_HEADER_LEN as u16);
        let kind = u16::from_le_bytes(header[6..8].try_into().unwrap());
        assert_eq!(kind, EXTENT_STORE_RECORD_KIND_SINGLE);
        let key_len = u64::from_le_bytes(header[8..16].try_into().unwrap());
        assert_eq!(key_len, 10);
        let value_len = u64::from_le_bytes(header[16..24].try_into().unwrap());
        assert_eq!(value_len, 100);
        let checksum = u64::from_le_bytes(header[24..32].try_into().unwrap());
        assert_eq!(checksum, 0xdeadbeef);
        let value_offset = u64::from_le_bytes(header[32..40].try_into().unwrap());
        assert_eq!(value_offset, 128);
        let record_len = u64::from_le_bytes(header[40..48].try_into().unwrap());
        assert_eq!(record_len, 4096);
    }

    #[test]
    fn encode_record_header_without_checksum_zeroes_checksum_field() {
        let mut header = [0xffu8; EXTENT_STORE_HEADER_LEN];
        encode_record_header_without_checksum(
            &mut header,
            EXTENT_STORE_RECORD_KIND_PACKED,
            5,
            50,
            64,
            4096,
        );
        let checksum_bytes = &header[24..32];
        assert_eq!(checksum_bytes, &[0u8; 8]);
        let kind = u16::from_le_bytes(header[6..8].try_into().unwrap());
        assert_eq!(kind, EXTENT_STORE_RECORD_KIND_PACKED);
    }

    // --- Packed write eligibility ---

    #[test]
    fn packed_write_eligible_rejects_empty_payload() {
        let write = ExtentStoreWrite {
            logical_locator: "key",
            payload: &[],
            checksum: None,
        };
        assert!(!packed_extent_store_write_eligible(&write));
    }

    #[test]
    fn packed_write_eligible_accepts_small_payload() {
        let payload = vec![1u8; 1024];
        let write = ExtentStoreWrite {
            logical_locator: "key",
            payload: &payload,
            checksum: None,
        };
        assert!(packed_extent_store_write_eligible(&write));
    }

    #[test]
    fn packed_write_eligible_rejects_oversized_payload() {
        let payload = vec![1u8; EXTENT_STORE_PACKED_BLOCK_MAX_PAYLOAD_BYTES as usize + 1];
        let write = ExtentStoreWrite {
            logical_locator: "key",
            payload: &payload,
            checksum: None,
        };
        assert!(!packed_extent_store_write_eligible(&write));
    }

    #[test]
    fn sector_writes_send_only_header_and_payload() {
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let pool = std::sync::Arc::new(ExtentStoreBufferPool::new(counters));
        let payload = vec![0x5au8; 1024];
        let sector = encode_extent_store_record("kv/sector", &payload, None, &pool, true)
            .expect("record should encode");
        let legacy = encode_extent_store_record("kv/sector", &payload, None, &pool, false)
            .expect("record should encode");

        // The slot stays alignment-sized; only the header sector and the
        // payload reach the device.
        assert_eq!(sector.record_len, 2 * EXTENT_STORE_ALIGNMENT);
        assert_eq!(sector.value_offset, EXTENT_STORE_ALIGNMENT);
        assert_eq!(sector.written_len(), 1536);
        assert_eq!(sector.chunk_at(0), Some((0, 512, 0)));
        assert_eq!(
            sector.chunk_at(512),
            Some((EXTENT_STORE_ALIGNMENT, 1024, 0))
        );
        assert_eq!(sector.chunk_at(1536), None);
        assert_eq!(
            sector
                .chunk_iovecs(EXTENT_STORE_ALIGNMENT, 0)
                .iter()
                .map(|iov| iov.iov_len)
                .sum::<usize>(),
            1024
        );

        // Without sector-granular I/O the whole slot is still written.
        assert_eq!(legacy.value_offset, EXTENT_STORE_ALIGNMENT);
        assert_eq!(legacy.written_len(), legacy.record_len as usize);
        assert_eq!(legacy.chunk_at(0), Some((0, legacy.record_len as usize, 0)));
    }

    #[test]
    fn sector_writes_round_trip_through_engine() {
        let root = test_extent_store_root("sector-writes-roundtrip");
        let payload = vec![0x5au8; 1024];
        let locator = {
            let engine = ExtentStoreEngine::new(root.path()).expect("extent store should start");
            let locator = engine
                .put("kv/sector-rt", &payload)
                .expect("sector write should succeed");
            let decoded = ExtentStoreLocator::decode(&locator).expect("locator should decode");
            assert_eq!(decoded.value_offset, EXTENT_STORE_ALIGNMENT);
            assert_eq!(decoded.record_len, 2 * EXTENT_STORE_ALIGNMENT);
            let mut read_back = vec![0u8; payload.len()];
            engine
                .get_decoded_into(&decoded, payload.len() as u64, &mut read_back)
                .expect("sector read should succeed");
            assert_eq!(read_back, payload);
            locator
        };

        // A restarted engine probes again and must read the record written
        // with that same probe result.
        let engine = ExtentStoreEngine::new(root.path()).expect("extent store should restart");
        let decoded = ExtentStoreLocator::decode(&locator).expect("locator should decode");
        let mut read_back = vec![0u8; payload.len()];
        engine
            .get_decoded_into(&decoded, payload.len() as u64, &mut read_back)
            .expect("restarted read should succeed");
        assert_eq!(read_back, payload);
        assert!(engine.delete(&locator).expect("delete should succeed"));
    }

    // --- direct_iovec_compatible ---

    #[test]
    fn direct_iovec_compatible_empty_is_always_compatible() {
        assert!(direct_iovec_compatible(&[]));
    }

    #[test]
    fn single_record_keeps_logical_length_but_aligns_physical_layout() {
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let pool = std::sync::Arc::new(ExtentStoreBufferPool::new(counters));
        let payload = vec![0x5au8; EXTENT_STORE_ALIGNMENT as usize + 17];
        let record = encode_extent_store_record("unaligned/key", &payload, None, &pool, false)
            .expect("record should encode");

        assert_eq!(record.value_len, payload.len() as u64);
        assert!(is_aligned_u64(record.value_offset));
        assert!(is_aligned_u64(record.record_len));
        assert!(record.value_offset + record.value_len <= record.record_len);

        let mut direct = AlignedExtentStoreBuffer::uninitialized(record.record_len as usize)
            .expect("direct record buffer should allocate");
        direct.fill(0xcd);
        materialize_direct_record_into(&record, &mut direct)
            .expect("record should materialize into aligned buffer");
        assert!(is_aligned_usize(direct.as_ptr() as usize));
        let value_start = record.value_offset as usize;
        let value_end = value_start + payload.len();
        assert_eq!(&direct[value_start..value_end], payload.as_slice());
        assert!(direct[value_end..record.record_len as usize]
            .iter()
            .all(|byte| *byte == 0));
    }

    #[test]
    fn single_record_alignment_boundaries_preserve_logical_bytes() {
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let pool = std::sync::Arc::new(ExtentStoreBufferPool::new(counters));
        let key_lengths = [
            1usize,
            EXTENT_STORE_ALIGNMENT as usize - EXTENT_STORE_HEADER_LEN,
            EXTENT_STORE_ALIGNMENT as usize - EXTENT_STORE_HEADER_LEN + 1,
        ];
        let value_lengths = [0usize, 1, 4095, 4096, 4097];

        for key_len in key_lengths {
            let key = "k".repeat(key_len);
            for value_len in value_lengths {
                let payload = vec![0xabu8; value_len];
                let record = encode_extent_store_record(&key, &payload, None, &pool, false)
                    .expect("boundary record should encode");
                let expected_value_offset = align_up(
                    (EXTENT_STORE_HEADER_LEN + key_len) as u64,
                    EXTENT_STORE_ALIGNMENT,
                );
                let expected_record_len = align_up(
                    expected_value_offset + value_len as u64,
                    EXTENT_STORE_ALIGNMENT,
                );
                assert_eq!(record.value_offset, expected_value_offset);
                assert_eq!(record.value_len, value_len as u64);
                assert_eq!(record.record_len, expected_record_len);

                let mut direct =
                    AlignedExtentStoreBuffer::uninitialized(record.record_len as usize)
                        .expect("boundary direct buffer should allocate");
                direct.fill(0xcd);
                materialize_direct_record_into(&record, &mut direct)
                    .expect("boundary record should materialize");
                let key_end = EXTENT_STORE_HEADER_LEN + key_len;
                let value_start = record.value_offset as usize;
                let value_end = value_start + value_len;
                assert_eq!(&direct[EXTENT_STORE_HEADER_LEN..key_end], key.as_bytes());
                assert!(direct[key_end..value_start].iter().all(|byte| *byte == 0));
                assert_eq!(&direct[value_start..value_end], payload.as_slice());
                assert!(direct[value_end..record.record_len as usize]
                    .iter()
                    .all(|byte| *byte == 0));
            }
        }
    }

    #[test]
    fn record_buffer_pool_does_not_reuse_oversized_buffer_or_wait_on_budget() {
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let max_bytes = 8 * EXTENT_STORE_ALIGNMENT as usize;
        let pool = std::sync::Arc::new(ExtentStoreBufferPool::new_with_max_bytes(
            counters, max_bytes,
        ));

        let oversized = pool
            .lease(max_bytes)
            .expect("oversized record buffer should allocate");
        drop(oversized);

        let leases = (0..8)
            .map(|_| {
                let lease = pool
                    .lease(EXTENT_STORE_ALIGNMENT as usize)
                    .expect("small record buffer should allocate without waiting");
                assert_eq!(
                    lease
                        .buffer
                        .as_ref()
                        .expect("leased buffer should exist")
                        .len(),
                    EXTENT_STORE_ALIGNMENT as usize
                );
                lease
            })
            .collect::<Vec<_>>();
        assert!(matches!(
            pool.lease(EXTENT_STORE_ALIGNMENT as usize),
            Err(StoreError::Backpressure(_))
        ));
        assert!(pool.state.lock().allocated_bytes <= max_bytes);
        drop(leases);
    }

    #[test]
    fn record_encoding_returns_backpressure_instead_of_self_deadlocking() {
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let max_bytes = 2 * EXTENT_STORE_ALIGNMENT as usize;
        let pool = std::sync::Arc::new(ExtentStoreBufferPool::new_with_max_bytes(
            counters, max_bytes,
        ));
        let key = "k".repeat(max_bytes - EXTENT_STORE_HEADER_LEN);

        assert!(matches!(
            encode_extent_store_record(&key, &[0x5a], None, &pool, false),
            Err(StoreError::Backpressure(_))
        ));
        assert!(pool.state.lock().allocated_bytes <= max_bytes);
    }

    #[test]
    fn packed_record_materializes_borrowed_slices_for_direct_io() {
        let counters = std::sync::Arc::new(ExtentStoreIoCounters::default());
        let pool = std::sync::Arc::new(ExtentStoreBufferPool::new(counters));
        let first = vec![0x11u8; 1536];
        let second = vec![0x22u8; 2049];
        let writes = [
            ExtentStoreWrite {
                logical_locator: "packed/direct/a",
                payload: &first,
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "packed/direct/b",
                payload: &second,
                checksum: None,
            },
        ];
        let mut packed = encode_packed_extent_store_records(&writes, &pool, false);
        let record = packed
            .pop()
            .expect("writes should form one packed record")
            .record
            .expect("packed record should encode");
        assert!(is_aligned_u64(record.value_offset));
        assert!(is_aligned_u64(record.record_len));

        let mut direct = AlignedExtentStoreBuffer::zeroed(record.record_len as usize)
            .expect("direct record buffer should allocate");
        materialize_direct_record_into(&record, &mut direct)
            .expect("packed record should materialize into aligned buffer");
        let value_start = record.value_offset as usize;
        let first_end = value_start + first.len();
        let second_end = first_end + second.len();
        assert_eq!(&direct[value_start..first_end], first.as_slice());
        assert_eq!(&direct[first_end..second_end], second.as_slice());
    }

    #[test]
    fn packed_unaligned_payloads_use_buffered_write_without_staging() {
        let root = test_extent_store_root("packed-direct-scratch-write");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let first = vec![0x11u8; 1536];
        let second = vec![0x22u8; 2049];
        let writes = [
            ExtentStoreWrite {
                logical_locator: "packed/direct-write/a",
                payload: &first,
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "packed/direct-write/b",
                payload: &second,
                checksum: None,
            },
        ];
        let before = engine.io_stats();
        let locators = engine
            .put_batch(&writes)
            .into_iter()
            .map(|result| result.expect("packed buffered write should succeed"))
            .collect::<Vec<_>>();
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.buffered_write_ops, 1);
        for ((locator, write), expected) in
            locators.iter().zip(writes.iter()).zip([&first, &second])
        {
            assert_eq!(
                engine
                    .get(locator, write.payload.len() as u64)
                    .expect("packed direct scratch payload should read")
                    .expect("packed direct scratch payload should exist"),
                expected.as_slice()
            );
        }
        drop(engine);

        let recovered =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("packed direct scratch engine should recover");
        for ((locator, write), expected) in
            locators.iter().zip(writes.iter()).zip([&first, &second])
        {
            assert_eq!(
                recovered
                    .get(locator, write.payload.len() as u64)
                    .expect("recovered packed payload should read")
                    .expect("recovered packed payload should exist"),
                expected.as_slice()
            );
        }
    }

    #[test]
    fn packed_aligned_payloads_use_direct_write_without_staging() {
        let root = test_extent_store_root("packed-direct-no-staging");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let first = aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 0x31);
        let second = aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 0x72);
        let writes = [
            ExtentStoreWrite {
                logical_locator: "packed/aligned/a",
                payload: first.as_slice(),
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "packed/aligned/b",
                payload: second.as_slice(),
                checksum: None,
            },
        ];

        let before = engine.io_stats();
        let locators = engine
            .put_batch(&writes)
            .into_iter()
            .map(|result| result.expect("packed aligned write should succeed"))
            .collect::<Vec<_>>();
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_write_ops, 1);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.buffered_write_ops, 0);

        for ((locator, write), expected) in
            locators.iter().zip(writes.iter()).zip([&first, &second])
        {
            assert_eq!(
                engine
                    .get(locator, write.payload.len() as u64)
                    .expect("packed aligned payload should read")
                    .expect("packed aligned payload should exist"),
                expected.as_slice()
            );
        }
    }

    #[test]
    fn unaligned_record_does_not_stage_or_downgrade_aligned_records() {
        let root = test_extent_store_root("direct-family-single-batch");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 512)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let first = aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 0x19);
        let staged = vec![0x4eu8; EXTENT_STORE_IO_WORKER_FIXED_BUFFER_MAX_BYTES + 777];
        let third = aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 0x83);
        let writes = [
            ExtentStoreWrite {
                logical_locator: "direct-family/direct-a",
                payload: first.as_slice(),
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "direct-family/scratch-b",
                payload: &staged,
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "direct-family/direct-c",
                payload: third.as_slice(),
                checksum: None,
            },
        ];

        let before = engine.io_stats();
        let results = engine.put_batch(&writes);
        for result in results {
            result.expect("direct-family write should succeed");
        }
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_write_ops, 2);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.buffered_write_ops, 1);
        // Sector-granular writes submit the header and the payload separately.
        assert_eq!(
            delta.worker_write_batch_ops,
            if engine.sector_writes { 6 } else { 3 }
        );
    }

    #[test]
    fn unaligned_payload_uses_buffered_io_without_staging() {
        let root = test_extent_store_root("direct-scratch-write");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 512)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let payload = vec![0x33u8; 256 * 1024 + 777];
        let before = engine.io_stats();
        let locator = engine
            .put("direct/scratch/unaligned", &payload)
            .expect("unaligned payload should write");
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.buffered_write_ops, 1);
        let mut destination = vec![0u8; payload.len()];
        let before_read = engine.io_stats();
        engine
            .get_into(&locator, payload.len() as u64, &mut destination)
            .expect("unaligned payload should read");
        let read_delta = engine.io_stats().delta_since(before_read);
        assert_eq!(read_delta.direct_scratch_read_ops, 0);
        assert_eq!(read_delta.buffered_read_ops, 1);
        assert_eq!(destination, payload);
        assert_eq!(
            engine
                .get(&locator, payload.len() as u64)
                .expect("payload should read")
                .expect("payload should exist"),
            payload
        );
    }

    #[test]
    fn blocking_unaligned_reads_use_final_buffer_without_staging() {
        let root = test_extent_store_root("blocking-unaligned-final-buffer");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        if engine
            .inner
            .lock()
            .segments
            .values()
            .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        engine.io = ExtentStoreIo::Blocking(Mutex::new(ExtentStoreBlockingIo));
        let before = engine.io_stats();

        for value_len in [1usize, 4095, 4097] {
            let payload = vec![(value_len % 251) as u8; value_len];
            let locator = engine
                .put(&format!("blocking/direct-scratch/{value_len}"), &payload)
                .expect("blocking direct scratch payload should write");
            let mut destination = vec![0u8; value_len];
            assert_eq!(
                engine
                    .get_into(&locator, value_len as u64, &mut destination)
                    .expect("blocking direct scratch payload should read"),
                Some(value_len)
            );
            assert_eq!(destination, payload);
        }
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.direct_scratch_read_ops, 0);
        assert_eq!(delta.buffered_write_ops, 3);
        assert_eq!(delta.buffered_read_ops, 3);
    }

    #[test]
    fn padded_final_buffer_reads_unaligned_logical_length_with_direct_io() {
        let root = test_extent_store_root("direct-padded-final-buffer");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let payload = vec![0x6du8; EXTENT_STORE_ALIGNMENT as usize + 17];
        let locator = engine
            .put("direct/padded-final-buffer", &payload)
            .expect("payload should write");
        let io_len = align_up(payload.len() as u64, EXTENT_STORE_ALIGNMENT) as usize;
        let mut destination =
            AlignedExtentStoreBuffer::uninitialized(io_len).expect("destination should allocate");
        destination.fill(0xcd);
        let before = engine.io_stats();

        assert_eq!(
            engine
                .get_batch_into(&mut [ExtentStoreRead {
                    locator: &locator,
                    expected_len: payload.len() as u64,
                    dst: &mut destination,
                    allow_intermediate_buffer: false,
                    allow_padded_direct_read: true,
                }])
                .pop()
                .expect("padded direct read should return a result")
                .expect("padded direct read should succeed"),
            Some(payload.len())
        );

        let delta = engine.io_stats().delta_since(before);
        assert_eq!(&destination[..payload.len()], payload.as_slice());
        assert_eq!(delta.direct_read_ops, 1);
        assert_eq!(delta.direct_scratch_read_ops, 0);
        assert_eq!(delta.buffered_read_ops, 0);
    }

    #[test]
    fn get_into_preserves_oversized_aligned_destination_tail() {
        let root = test_extent_store_root("direct-read-tail");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        let payload = vec![0x4au8; EXTENT_STORE_ALIGNMENT as usize + 17];
        let locator = engine
            .put("direct/read-tail", &payload)
            .expect("payload should write");
        let io_len = align_up(payload.len() as u64, EXTENT_STORE_ALIGNMENT) as usize;
        let mut destination =
            AlignedExtentStoreBuffer::uninitialized(io_len).expect("destination should allocate");
        destination.fill(0xcd);

        assert_eq!(
            engine
                .get_into(&locator, payload.len() as u64, &mut destination)
                .expect("logical get should succeed"),
            Some(payload.len())
        );
        assert_eq!(&destination[..payload.len()], payload.as_slice());
        assert!(destination[payload.len()..]
            .iter()
            .all(|byte| *byte == 0xcd));
    }

    #[test]
    fn packed_restore_reads_each_final_buffer_without_coalescing_copy() {
        let root = test_extent_store_root("packed-final-buffers");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let first = vec![0x31u8; 1536];
        let second = vec![0x72u8; 2049];
        let writes = [
            ExtentStoreWrite {
                logical_locator: "packed/final/a",
                payload: &first,
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "packed/final/b",
                payload: &second,
                checksum: None,
            },
        ];
        let locators = engine
            .put_batch(&writes)
            .into_iter()
            .map(|result| result.expect("packed payload should write"))
            .collect::<Vec<_>>();
        let mut first_dst =
            AlignedExtentStoreBuffer::uninitialized(EXTENT_STORE_ALIGNMENT as usize)
                .expect("first destination should allocate");
        let mut second_dst =
            AlignedExtentStoreBuffer::uninitialized(EXTENT_STORE_ALIGNMENT as usize)
                .expect("second destination should allocate");
        first_dst.fill(0xcd);
        second_dst.fill(0xcd);
        let mut reads = [
            ExtentStoreRead {
                locator: &locators[0],
                expected_len: first.len() as u64,
                dst: &mut first_dst,
                allow_intermediate_buffer: false,
                allow_padded_direct_read: false,
            },
            ExtentStoreRead {
                locator: &locators[1],
                expected_len: second.len() as u64,
                dst: &mut second_dst,
                allow_intermediate_buffer: false,
                allow_padded_direct_read: false,
            },
        ];
        let before = engine.io_stats();

        let results = engine.get_batch_into(&mut reads);

        assert!(results.into_iter().all(|result| result.is_ok()));
        assert_eq!(&first_dst[..first.len()], first.as_slice());
        assert_eq!(&second_dst[..second.len()], second.as_slice());
        assert!(first_dst[first.len()..].iter().all(|byte| *byte == 0xcd));
        assert!(second_dst[second.len()..].iter().all(|byte| *byte == 0xcd));
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_scratch_read_ops, 0);
        assert_eq!(delta.coalesced_read_groups, 0);
        assert_eq!(delta.direct_read_ops + delta.buffered_read_ops, 2);
    }

    #[test]
    fn blocking_aligned_payload_uses_direct_read_and_write() {
        let root = test_extent_store_root("blocking-direct-aligned");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        if engine
            .inner
            .lock()
            .segments
            .values()
            .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        engine.io = ExtentStoreIo::Blocking(Mutex::new(ExtentStoreBlockingIo));
        let mut payload = AlignedExtentStoreBuffer::uninitialized(EXTENT_STORE_ALIGNMENT as usize)
            .expect("aligned payload should allocate");
        payload.fill(0x7c);
        let before = engine.io_stats();

        let locator = engine
            .put("blocking/direct/aligned", &payload)
            .expect("blocking direct payload should write");
        let mut destination =
            AlignedExtentStoreBuffer::uninitialized(EXTENT_STORE_ALIGNMENT as usize)
                .expect("aligned destination should allocate");
        assert_eq!(
            engine
                .get_into(&locator, payload.len() as u64, &mut destination)
                .expect("blocking direct payload should read"),
            Some(payload.len())
        );
        assert_eq!(&*destination, &*payload);
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_write_ops, 1);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.buffered_write_ops, 0);
        assert_eq!(delta.direct_read_ops, 1);
        assert_eq!(delta.direct_scratch_read_ops, 0);
        assert_eq!(delta.buffered_read_ops, 0);
    }

    #[test]
    fn direct_scratch_read_reuses_larger_buffer_without_overreading() {
        let root = test_extent_store_root("direct-scratch-read-reuse");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 512)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let large = vec![0x41u8; 2 * EXTENT_STORE_ALIGNMENT as usize + 777];
        let small = vec![0x92u8; EXTENT_STORE_ALIGNMENT as usize + 123];
        let large_locator = engine
            .put("direct/scratch/reuse-large", &large)
            .expect("large scratch payload should write");
        let small_locator = engine
            .put("direct/scratch/reuse-small", &small)
            .expect("small scratch payload should write");

        let mut large_dst = vec![0u8; large.len()];
        let mut large_reads = [ExtentStoreRead {
            locator: &large_locator,
            expected_len: large.len() as u64,
            dst: &mut large_dst,
            allow_intermediate_buffer: true,
            allow_padded_direct_read: false,
        }];
        assert_eq!(
            engine
                .get_batch_into(&mut large_reads)
                .pop()
                .expect("large scratch read should return a result")
                .expect("large scratch payload should read"),
            Some(large.len())
        );
        assert_eq!(large_dst, large);

        let before = engine.io_stats();
        let mut small_dst = vec![0u8; small.len()];
        let mut small_reads = [ExtentStoreRead {
            locator: &small_locator,
            expected_len: small.len() as u64,
            dst: &mut small_dst,
            allow_intermediate_buffer: true,
            allow_padded_direct_read: false,
        }];
        assert_eq!(
            engine
                .get_batch_into(&mut small_reads)
                .pop()
                .expect("small scratch read should return a result")
                .expect("small scratch payload should read"),
            Some(small.len())
        );
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(small_dst, small);
        assert_eq!(delta.direct_scratch_read_ops, 1);
        assert_eq!(
            delta.direct_scratch_read_bytes,
            align_up(small.len() as u64, EXTENT_STORE_ALIGNMENT)
        );
        assert!(delta.scratch_reuse_ops >= 1);
        let read_arena = match &engine.io {
            ExtentStoreIo::WorkerPair(pair) => pair.read_worker.scratch_arena(),
            ExtentStoreIo::Blocking(_) => unreachable!("worker pair checked above"),
        };
        assert_eq!(read_arena.state.lock().leased_bytes, 0);
    }

    #[test]
    fn direct_scratch_pool_respects_write_byte_budget() {
        let root = test_extent_store_root("direct-scratch-pool-budget");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        let arena = match &engine.io {
            ExtentStoreIo::WorkerPair(pair) => pair.write_worker.scratch_arena(),
            ExtentStoreIo::Blocking(_) => return,
        };
        let oversized = arena
            .lease(EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_MAX_INFLIGHT_BYTES)
            .expect("full-budget scratch lease should allocate");
        drop(oversized);
        let small = arena
            .lease(EXTENT_STORE_ALIGNMENT as usize)
            .expect("small lease should evict rather than reuse full-budget buffer");
        assert_eq!(
            small
                .buffer
                .as_ref()
                .expect("small scratch buffer should exist")
                .len(),
            EXTENT_STORE_ALIGNMENT as usize
        );
        drop(small);

        let lease_len = 8 * 1024 * 1024;
        let leases = (0..8)
            .map(|_| {
                arena
                    .lease(lease_len)
                    .expect("scratch lease should allocate")
            })
            .collect::<Vec<_>>();
        {
            let state = arena.state.lock();
            assert_eq!(state.allocated_bytes, 8 * lease_len);
            assert_eq!(state.leased_bytes, 8 * lease_len);
        }

        assert!(matches!(
            arena.lease(lease_len),
            Err(StoreError::Backpressure(_))
        ));
        drop(leases);
        let acquired = arena
            .lease(lease_len)
            .expect("scratch lease should acquire after budget is released");
        {
            let state = arena.state.lock();
            assert_eq!(state.allocated_bytes, 8 * lease_len);
            assert_eq!(state.leased_bytes, lease_len);
        }
        drop(acquired);

        let stats = engine.io_stats();
        assert!(
            stats.scratch_pool_bytes
                <= EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_MAX_INFLIGHT_BYTES as u64
        );
        assert!(stats.scratch_pool_buffers <= EXTENT_STORE_IO_WORKER_FIXED_BUFFER_SLOTS as u64);
    }

    #[test]
    fn direct_scratch_budget_exhaustion_records_buffered_fallback() {
        let root = test_extent_store_root("direct-scratch-budget-fallback");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 256)
                .expect("engine should start");
        let arena = match &engine.io {
            ExtentStoreIo::WorkerPair(pair) => pair.write_worker.scratch_arena(),
            ExtentStoreIo::Blocking(_) => return,
        };
        if engine
            .inner
            .lock()
            .segments
            .values()
            .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let budget = arena
            .lease(EXTENT_STORE_IO_WORKER_WRITE_PIPELINE_MAX_INFLIGHT_BYTES)
            .expect("test should reserve the complete write scratch budget");
        let payload = vec![0x6du8; 256 * 1024 + 777];
        let before = engine.io_stats();

        let locator = engine
            .put("direct/scratch/budget-fallback", &payload)
            .expect("scratch pressure should fall back to buffered write");
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_scratch_write_ops, 0);
        assert_eq!(delta.direct_write_ops, 0);
        assert_eq!(delta.buffered_write_ops, 1);

        let restored = engine
            .get(&locator, payload.len() as u64)
            .expect("fallback payload should read")
            .expect("fallback payload should exist");
        assert_eq!(restored, payload);
        drop(budget);
    }

    #[test]
    fn direct_scratch_eviction_unbinds_fixed_buffer_before_reusing_slot() {
        let root = test_extent_store_root("direct-scratch-fixed-buffer-eviction");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        let (queue, counters) = match &engine.io {
            ExtentStoreIo::WorkerPair(pair) => (
                pair.write_worker.queue.clone(),
                pair.write_worker.counters.clone(),
            ),
            ExtentStoreIo::Blocking(_) => return,
        };
        let arena = std::sync::Arc::new(ExtentStoreScratchArena {
            queue,
            state: Mutex::new(ExtentStoreScratchArenaState {
                buffers: Vec::new(),
                retired_buffers: Vec::new(),
                allocated_bytes: 0,
                leased_bytes: 0,
            }),
            counters,
            is_read: false,
            max_bytes: 2 * EXTENT_STORE_ALIGNMENT as usize,
        });

        let first = arena
            .lease(EXTENT_STORE_ALIGNMENT as usize)
            .expect("first fixed scratch should allocate");
        let Some(first_slot) = first.fixed_slot else {
            return;
        };
        drop(first);

        let replacement = arena
            .lease(2 * EXTENT_STORE_ALIGNMENT as usize)
            .expect("eviction should release enough budget for replacement");
        assert_eq!(replacement.fixed_slot, Some(first_slot));
        {
            let state = arena.state.lock();
            assert_eq!(state.allocated_bytes, 2 * EXTENT_STORE_ALIGNMENT as usize);
            assert_eq!(state.leased_bytes, 2 * EXTENT_STORE_ALIGNMENT as usize);
            assert!(state.retired_buffers.is_empty());
        }
        drop(replacement);
    }

    #[test]
    fn fatal_ring_error_closes_worker_after_direct_write_failure() {
        let root = test_extent_store_root("direct-fatal-ring-error");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        let worker = match &engine.io {
            ExtentStoreIo::WorkerPair(pair) => &pair.write_worker,
            ExtentStoreIo::Blocking(_) => return,
        };
        worker
            .queue
            .fail_after_submit
            .store(true, AtomicOrdering::SeqCst);
        let payload = aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 0x5a);

        assert!(matches!(
            engine.put("fatal-ring/first", payload.as_slice()),
            Err(StoreError::Transport(_))
        ));
        assert!(worker.queue.state.lock().shutdown);
        assert_eq!(worker.scratch_arena.state.lock().leased_bytes, 0);
        assert!(matches!(
            engine.put("fatal-ring/second", payload.as_slice()),
            Err(StoreError::Transport(_))
        ));
    }

    #[test]
    fn buffered_record_does_not_downgrade_direct_records_in_same_batch() {
        let root = test_extent_store_root("mixed-direct-buffered-write");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 1024)
                .expect("engine should start");
        if !matches!(&engine.io, ExtentStoreIo::WorkerPair(_))
            || engine
                .inner
                .lock()
                .segments
                .values()
                .any(|segment| segment.direct_file.is_none())
        {
            return;
        }
        let first = aligned_kvcache_payload(EXTENT_STORE_ALIGNMENT as usize, 0x41);
        let buffered = vec![0x52u8; EXTENT_STORE_DIRECT_SCRATCH_MAX_RECORD_LEN as usize + 777];
        let third = aligned_kvcache_payload((EXTENT_STORE_ALIGNMENT * 2) as usize, 0x63);
        let writes = [
            ExtentStoreWrite {
                logical_locator: "mixed/direct/a",
                payload: first.as_slice(),
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "mixed/buffered/b",
                payload: &buffered,
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "mixed/direct/c",
                payload: third.as_slice(),
                checksum: None,
            },
        ];

        let before = engine.io_stats();
        let locators = engine
            .put_batch(&writes)
            .into_iter()
            .map(|result| result.expect("mixed batch write should succeed"))
            .collect::<Vec<_>>();
        let delta = engine.io_stats().delta_since(before);
        assert_eq!(delta.direct_write_ops, 2);
        assert_eq!(delta.buffered_write_ops, 1);
        assert_eq!(delta.buffered_write_blocking_batches, 0);
        for (locator, write) in locators.iter().zip(writes.iter()) {
            let decoded = ExtentStoreLocator::decode(locator).expect("mixed locator should decode");
            assert_eq!(decoded.value_len, write.payload.len() as u64);
            assert_eq!(
                engine
                    .get(locator, write.payload.len() as u64)
                    .expect("mixed batch payload should read")
                    .expect("mixed batch payload should exist"),
                write.payload
            );
        }
    }

    // --- Engine put/get/delete lifecycle ---

    #[test]
    fn engine_put_get_delete_lifecycle() {
        let root = test_extent_store_root("lifecycle");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let payload = b"hello extent store";
        let locator = engine
            .put("logical/lifecycle-key", payload)
            .expect("put should succeed");
        assert!(ExtentStoreEngine::is_extent_store_locator(&locator));

        let data = engine
            .get(&locator, payload.len() as u64)
            .expect("get should succeed")
            .expect("data should exist");
        assert_eq!(data, payload);

        let deleted = engine.delete(&locator).expect("delete should succeed");
        assert!(deleted);

        let after_delete = engine.get(&locator, payload.len() as u64);
        assert!(
            after_delete.is_err(),
            "get after delete should return NotFound error"
        );
    }

    #[test]
    fn engine_rejects_locator_value_outside_record_before_io() {
        let root = test_extent_store_root("locator-value-outside-record");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let locator = engine
            .put("logical/invalid-value-bounds", b"payload")
            .expect("seed record should write");
        let mut locator = ExtentStoreLocator::decode(&locator).expect("locator should decode");
        locator.value_offset = locator.record_len;
        locator.value_len = 1;

        let error = engine
            .get(&locator.encode(), 1)
            .expect_err("out-of-record value must fail before I/O");
        assert!(matches!(error, StoreError::InvalidState(_)));
        assert!(error.to_string().contains("value exceeds record bounds"));
    }

    #[test]
    fn batch_validates_every_locator_when_segment_files_are_cached() {
        let root = test_extent_store_root("batch-validates-every-locator");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let payload = b"valid-payload";
        let valid = engine
            .put("logical/batch-valid", payload)
            .expect("seed record should write");
        let mut invalid = ExtentStoreLocator::decode(&valid).expect("locator should decode");
        invalid.value_offset = invalid.record_len;
        invalid.value_len = 1;
        let invalid = invalid.encode();
        let mut valid_dst = vec![0u8; payload.len()];
        let mut invalid_dst = vec![0u8; 1];
        let mut reads = [
            ExtentStoreRead {
                locator: &valid,
                expected_len: payload.len() as u64,
                dst: &mut valid_dst,
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            },
            ExtentStoreRead {
                locator: &invalid,
                expected_len: 1,
                dst: &mut invalid_dst,
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            },
        ];

        let results = engine.get_batch_into(&mut reads);
        assert_eq!(
            results[0]
                .as_ref()
                .expect("valid locator should read successfully"),
            &Some(payload.len())
        );
        assert!(matches!(results[1], Err(StoreError::InvalidState(_))));
        assert_eq!(valid_dst, payload);
        assert_eq!(invalid_dst, vec![0u8; 1]);
    }

    #[test]
    fn engine_put_batch_writes_multiple_records() {
        let root = test_extent_store_root("batch-write");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        let writes = vec![
            ExtentStoreWrite {
                logical_locator: "batch/a",
                payload: b"alpha",
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "batch/b",
                payload: b"bravo",
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "batch/c",
                payload: b"charlie",
                checksum: None,
            },
        ];
        let results = engine.put_batch(&writes);
        assert_eq!(results.len(), 3);
        for (i, result) in results.iter().enumerate() {
            let locator = result.as_ref().expect("batch write should succeed");
            let data = engine
                .get(locator, writes[i].payload.len() as u64)
                .expect("get should succeed")
                .expect("data should exist");
            assert_eq!(data, writes[i].payload);
        }
    }

    #[test]
    fn engine_get_into_writes_to_caller_buffer() {
        let root = test_extent_store_root("get-into");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let payload = b"get-into-payload-data";
        let locator = engine
            .put("logical/get-into", payload)
            .expect("put should succeed");
        let mut buffer = vec![0u8; payload.len()];
        let bytes = engine
            .get_into(&locator, payload.len() as u64, &mut buffer)
            .expect("get_into should succeed")
            .expect("data should exist");
        assert_eq!(bytes, payload.len());
        assert_eq!(&buffer, payload);
    }

    #[test]
    fn engine_delete_nonexistent_returns_false() {
        let root = test_extent_store_root("delete-missing");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let locator = engine
            .put("logical/to-delete", b"data")
            .expect("put should succeed");
        engine
            .delete(&locator)
            .expect("first delete should succeed");
        let second = engine
            .delete(&locator)
            .expect("second delete should not error");
        assert!(!second);
    }

    #[test]
    fn engine_maintenance_stats_tracks_live_and_dead() {
        let root = test_extent_store_root("maintenance-stats");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 64)
                .expect("engine should start");
        let stats_before = engine.maintenance_stats();
        assert_eq!(stats_before.live_bytes, 0);

        let payload = vec![0u8; 128];
        let loc1 = engine.put("stats/a", &payload).expect("put a");
        let _loc2 = engine.put("stats/b", &payload).expect("put b");
        let stats_after_put = engine.maintenance_stats();
        assert!(stats_after_put.live_bytes > 0);

        engine.delete(&loc1).expect("delete a");
        let stats_after_del = engine.maintenance_stats();
        assert!(stats_after_del.dead_bytes > 0);
        assert!(stats_after_del.live_bytes < stats_after_put.live_bytes);
    }

    #[test]
    fn engine_reuses_exact_size_deleted_extent() {
        let root = test_extent_store_root("reuse-exact");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let first_payload = b"reuse-first-payload";
        let second_payload = b"reuse-secondpayload";
        assert_eq!(first_payload.len(), second_payload.len());

        let first_locator = engine
            .put("reuse/a", first_payload)
            .expect("first put should succeed");
        let first_decoded = ExtentStoreLocator::decode(&first_locator).expect("decode first");
        assert!(engine.delete(&first_locator).expect("delete first"));

        let second_locator = engine
            .put("reuse/b", second_payload)
            .expect("second put should succeed");
        let second_decoded = ExtentStoreLocator::decode(&second_locator).expect("decode second");

        assert_eq!(second_decoded.segment_id, first_decoded.segment_id);
        assert_eq!(second_decoded.offset, first_decoded.offset);
        assert_eq!(second_decoded.record_len, first_decoded.record_len);
        assert_ne!(second_decoded.generation, first_decoded.generation);
        assert!(engine
            .get(&first_locator, first_payload.len() as u64)
            .is_err());
        let second = engine
            .get(&second_locator, second_payload.len() as u64)
            .expect("second get should succeed")
            .expect("second payload should exist");
        assert_eq!(second, second_payload);
        let stats = engine.maintenance_stats();
        assert_eq!(stats.dead_bytes, 0);
    }

    #[test]
    fn engine_reused_packed_extent_can_store_single_record() {
        let root = test_extent_store_root("reuse-packed-as-single");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let first = b"packed-a";
        let second = b"packed-b";
        let packed = [
            ExtentStoreWrite {
                logical_locator: "packed/a",
                payload: first,
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "packed/b",
                payload: second,
                checksum: None,
            },
        ];
        let packed_locators = engine.put_batch(&packed);
        let first_locator = packed_locators[0]
            .as_ref()
            .expect("first packed put should succeed");
        let first_decoded = ExtentStoreLocator::decode(first_locator).expect("decode first");
        let second_locator = packed_locators[1]
            .as_ref()
            .expect("second packed put should succeed");
        assert!(engine
            .delete(first_locator)
            .expect("delete first packed entry"));
        assert!(engine
            .delete(second_locator)
            .expect("delete second packed entry"));

        let single_payload = vec![9u8; first_decoded.value_len as usize * 2];
        let single_locator = engine
            .put("single/reuse-packed-space", &single_payload)
            .expect("single put should reuse packed block space");
        let single_decoded = ExtentStoreLocator::decode(&single_locator).expect("decode single");

        assert_eq!(single_decoded.segment_id, first_decoded.segment_id);
        assert_eq!(single_decoded.offset, first_decoded.offset);
        assert_eq!(single_decoded.record_len, first_decoded.record_len);
        let data = engine
            .get(&single_locator, single_payload.len() as u64)
            .expect("single get should not use stale packed state")
            .expect("single payload should exist");
        assert_eq!(data, single_payload);
    }

    #[test]
    fn engine_pending_delete_defers_extent_reuse_until_waiters_finish() {
        let root = test_extent_store_root("pending-delete-reuse");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let packed = [
            ExtentStoreWrite {
                logical_locator: "pending/a",
                payload: b"pending-a",
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "pending/b",
                payload: b"pending-b",
                checksum: None,
            },
        ];
        let packed_locators = engine.put_batch(&packed);
        let first_locator = packed_locators[0]
            .as_ref()
            .expect("first packed put should succeed");
        let first_decoded = ExtentStoreLocator::decode(first_locator).expect("decode first");
        let pending_key = (
            first_decoded.segment_id,
            first_decoded.offset,
            first_decoded.record_len,
        );
        engine.inner.lock().pending_deletes.insert(
            pending_key,
            ExtentStorePendingDelete {
                waiters: 1,
                free_extent: false,
            },
        );

        assert!(engine
            .delete(first_locator)
            .expect("delete first packed entry"));
        assert!(engine
            .delete(
                packed_locators[1]
                    .as_ref()
                    .expect("second packed put should succeed")
            )
            .expect("delete second packed entry"));
        {
            let inner = engine.inner.lock();
            assert_eq!(inner.pending_deletes[&pending_key].waiters, 1);
            assert!(inner
                .free_extents
                .exact_offsets_by_len
                .get(&first_decoded.record_len)
                .is_none_or(|offsets| !offsets.contains(&(pending_key.0, pending_key.1))));
        }

        {
            let mut inner = engine.inner.lock();
            assert!(complete_pending_delete_locked(&mut inner, pending_key, false).is_none());
            assert!(inner
                .free_extents
                .exact_offsets_by_len
                .get(&first_decoded.record_len)
                .is_some_and(|offsets| offsets.contains(&(pending_key.0, pending_key.1))));
        }

        let single_payload = vec![7u8; first_decoded.value_len as usize * 2];
        let single_locator = engine
            .put("pending/reuse", &single_payload)
            .expect("single put should reuse released packed extent");
        let single_decoded = ExtentStoreLocator::decode(&single_locator).expect("decode single");
        assert_eq!(single_decoded.segment_id, first_decoded.segment_id);
        assert_eq!(single_decoded.offset, first_decoded.offset);
        assert_eq!(single_decoded.record_len, first_decoded.record_len);
        assert_eq!(
            engine
                .get(&single_locator, single_payload.len() as u64)
                .expect("single get should succeed")
                .expect("single payload should exist"),
            single_payload
        );
    }

    #[test]
    fn engine_delete_after_restart_advances_reuse_generation() {
        let root = test_extent_store_root("reuse-generation-after-restart");
        let payload_a = b"generation-a";
        let payload_b = b"generation-b";
        let payload_c = b"generation-c";
        assert_eq!(payload_a.len(), payload_b.len());
        assert_eq!(payload_b.len(), payload_c.len());
        let second_locator;
        let second_decoded;
        {
            let engine =
                ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                    .expect("engine should start");
            let first_locator = engine.put("gen/a", payload_a).expect("first put");
            assert!(engine.delete(&first_locator).expect("delete first"));
            second_locator = engine.put("gen/b", payload_b).expect("second put");
            second_decoded = ExtentStoreLocator::decode(&second_locator).expect("decode second");
        }

        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should recover");
        assert!(engine
            .delete(&second_locator)
            .expect("delete recovered second"));
        let third_locator = engine.put("gen/c", payload_c).expect("third put");
        let third_decoded = ExtentStoreLocator::decode(&third_locator).expect("decode third");

        assert_eq!(third_decoded.segment_id, second_decoded.segment_id);
        assert_eq!(third_decoded.offset, second_decoded.offset);
        assert!(third_decoded.generation > second_decoded.generation);
    }

    #[test]
    fn engine_put_rejects_generation_overflow() {
        let root = test_extent_store_root("generation-overflow-put");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        engine.inner.lock().generation = u64::MAX;

        assert!(engine.put("overflow/put", b"payload").is_err());
    }

    #[test]
    fn engine_delete_rejects_locator_generation_overflow() {
        let root = test_extent_store_root("generation-overflow-delete");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should start");
        let locator = engine
            .put("overflow/delete", b"payload")
            .expect("put should succeed");
        let mut decoded = ExtentStoreLocator::decode(&locator).expect("decode locator");
        decoded.generation = u64::MAX;

        assert!(engine.delete(&decoded.encode()).is_err());
    }

    #[test]
    fn engine_recovers_reusable_exact_extent_after_restart() {
        let root = test_extent_store_root("reuse-exact-restart");
        let first_payload = b"restart-first";
        let second_payload = b"restart-other";
        assert_eq!(first_payload.len(), second_payload.len());
        let first_locator;
        let first_decoded;
        {
            let engine =
                ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                    .expect("engine should start");
            first_locator = engine
                .put("restart/a", first_payload)
                .expect("first put should succeed");
            first_decoded = ExtentStoreLocator::decode(&first_locator).expect("decode first");
            assert!(engine.delete(&first_locator).expect("delete first"));
        }

        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 8)
                .expect("engine should recover");
        let second_locator = engine
            .put("restart/b", second_payload)
            .expect("second put should succeed");
        let second_decoded = ExtentStoreLocator::decode(&second_locator).expect("decode second");

        assert_eq!(second_decoded.segment_id, first_decoded.segment_id);
        assert_eq!(second_decoded.offset, first_decoded.offset);
        assert_eq!(second_decoded.record_len, first_decoded.record_len);
        assert!(second_decoded.generation > first_decoded.generation);
        assert!(engine
            .get(&first_locator, first_payload.len() as u64)
            .is_err());
        let second = engine
            .get(&second_locator, second_payload.len() as u64)
            .expect("second get should succeed")
            .expect("second payload should exist");
        assert_eq!(second, second_payload);
    }

    #[test]
    fn engine_segment_rollover_on_full() {
        let root = test_extent_store_root("segment-rollover");
        let segment_size = EXTENT_STORE_ALIGNMENT * 2;
        let engine = ExtentStoreEngine::new_with_segment_size(root.path(), segment_size)
            .expect("engine should start");
        let payload = vec![1u8; EXTENT_STORE_ALIGNMENT as usize];
        let loc1 = engine.put("rollover/a", &payload).expect("first put");
        let loc2 = engine
            .put("rollover/b", &payload)
            .expect("second put triggers rollover");
        let decoded1 = ExtentStoreLocator::decode(&loc1).expect("decode loc1");
        let decoded2 = ExtentStoreLocator::decode(&loc2).expect("decode loc2");
        assert!(
            decoded2.segment_id > decoded1.segment_id,
            "second write should be in new segment"
        );
    }

    #[test]
    fn engine_rollover_removes_dead_active_segment() {
        let root = test_extent_store_root("rollover-dead-active");
        let segment_size = EXTENT_STORE_ALIGNMENT * 2;
        let engine = ExtentStoreEngine::new_with_segment_size(root.path(), segment_size)
            .expect("engine should start");

        let first = engine
            .put("rollover-dead-active/a", b"payload")
            .expect("first put should succeed");
        let first_segment_id = ExtentStoreLocator::decode(&first)
            .expect("first locator should decode")
            .segment_id;
        let first_segment_path = root
            .path()
            .join("segments")
            .join(format!("{first_segment_id:016x}.seg"));
        assert!(first_segment_path.exists());

        assert!(engine.delete(&first).expect("delete should succeed"));
        assert!(
            first_segment_path.exists(),
            "active segment is cleaned when a later rollover seals it"
        );

        // One byte beyond a block forces a 3-block aligned record. That cannot
        // reuse the deleted 2-block extent and therefore exercises rollover.
        let rollover_payload = vec![2u8; EXTENT_STORE_ALIGNMENT as usize + 1];
        let second = engine
            .put("rollover-dead-active/b", &rollover_payload)
            .expect("second put should trigger rollover");
        let second_segment_id = ExtentStoreLocator::decode(&second)
            .expect("second locator should decode")
            .segment_id;
        assert!(second_segment_id > first_segment_id);
        assert!(!first_segment_path.exists());
    }

    // --- parse_locator_hex edge case ---

    #[test]
    fn parse_locator_hex_none_returns_error() {
        let result = parse_locator_hex(None, "test_field");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("test_field"));
    }

    #[test]
    fn parse_locator_hex_empty_string_returns_error() {
        let result = parse_locator_hex(Some(""), "offset");
        assert!(result.is_err());
    }

    // --- Orphan sweep ---

    fn orphan_sweep_cutoff() -> std::time::SystemTime {
        std::time::SystemTime::now() + std::time::Duration::from_secs(60)
    }

    // Fills the first segment and returns the locators that landed in it. The
    // segment is sealed once the engine rolls over to the next one.
    fn fill_first_segment(engine: &ExtentStoreEngine, payload_len: usize) -> Vec<String> {
        let mut locators = Vec::new();
        while engine.inner.lock().active_segment_id == 1 {
            let payload = vec![0x5au8; payload_len];
            let locator = engine
                .put(&format!("kv/orphan/{}", locators.len()), payload.as_slice())
                .expect("orphan sweep test write should succeed");
            if ExtentStoreLocator::decode(&locator)
                .expect("put returns an extent store locator")
                .segment_id
                == 1
            {
                locators.push(locator);
            }
            assert!(
                locators.len() < 128,
                "segment should seal after a few writes"
            );
        }
        locators
    }

    #[test]
    fn extent_store_orphan_sweep_reclaims_records_without_routes() {
        let root = test_extent_store_root("orphan-sweep-unreferenced");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), 64 * 1024).expect("engine");
        let sealed = fill_first_segment(&engine, 2048);
        assert!(
            sealed.len() >= 3,
            "expected several records in the sealed segment"
        );

        let keep = sealed[0].clone();
        let mut live = ExtentStoreLiveIndex::default();
        assert!(live.insert_locator(&keep));

        let before = engine.maintenance_stats();
        let stats = engine.orphan_sweep(&live, 4, orphan_sweep_cutoff());
        let after = engine.maintenance_stats();

        assert_eq!(stats.scanned_segments, 1);
        assert_eq!(stats.reclaimed_records as usize, sealed.len() - 1);
        assert_eq!(stats.unlinked_segments, 0);
        assert!(after.live_bytes < before.live_bytes);
        assert!(engine.get(&keep, 2048).expect("live read").is_some());
    }

    #[test]
    fn extent_store_orphan_sweep_unlinks_a_fully_orphaned_segment() {
        let root = test_extent_store_root("orphan-sweep-unlink");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), 64 * 1024).expect("engine");
        let sealed = fill_first_segment(&engine, 2048);
        let before = engine.maintenance_stats();

        let stats = engine.orphan_sweep(&ExtentStoreLiveIndex::default(), 4, orphan_sweep_cutoff());
        let after = engine.maintenance_stats();

        assert_eq!(stats.scanned_segments, 1);
        assert_eq!(stats.reclaimed_records as usize, sealed.len());
        assert_eq!(stats.unlinked_segments, 1);
        assert_eq!(after.segment_count + 1, before.segment_count);
        assert!(!root
            .path()
            .join("segments")
            .join(format!("{:016x}.seg", 1))
            .exists());
    }

    #[test]
    fn extent_store_orphan_sweep_skips_segments_inside_the_grace_window() {
        let root = test_extent_store_root("orphan-sweep-grace");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), 64 * 1024).expect("engine");
        let sealed = fill_first_segment(&engine, 2048);

        let cutoff = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        let stats = engine.orphan_sweep(&ExtentStoreLiveIndex::default(), 4, cutoff);

        assert_eq!(stats.scanned_segments, 0);
        assert_eq!(stats.reclaimed_records, 0);
        assert!(engine
            .get(&sealed[0], 2048)
            .expect("record written inside the grace window stays readable")
            .is_some());
    }

    #[test]
    fn extent_store_orphan_sweep_reclaims_entries_of_a_partially_referenced_packed_block() {
        let root = test_extent_store_root("orphan-sweep-packed");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), 256 * 1024).expect("engine");
        let mut locators = Vec::new();
        while engine.inner.lock().active_segment_id == 1 {
            let payloads = [
                (format!("kv/packed/{}", locators.len()), vec![0x33u8; 256]),
                (
                    format!("kv/packed/{}", locators.len() + 1),
                    vec![0x44u8; 256],
                ),
            ];
            let writes = payloads
                .iter()
                .map(|(key, payload)| ExtentStoreWrite {
                    logical_locator: key.as_str(),
                    payload: payload.as_slice(),
                    checksum: None,
                })
                .collect::<Vec<_>>();
            for result in engine.put_batch(&writes) {
                locators.push(result.expect("packed write should succeed"));
            }
            assert!(
                locators.len() < 256,
                "segment should seal after a few batches"
            );
        }
        assert!(
            locators.len() >= 4,
            "expected packed blocks in the sealed segment"
        );

        let mut live = ExtentStoreLiveIndex::default();
        assert!(live.insert_locator(&locators[0]));
        let stats = engine.orphan_sweep(&live, 4, orphan_sweep_cutoff());

        assert_eq!(stats.scanned_segments, 1);
        assert!(stats.reclaimed_records > 0);
        assert_eq!(stats.unlinked_segments, 0);
        assert!(engine
            .get(&locators[0], 256)
            .expect("referenced packed entry stays readable")
            .is_some());
    }

    #[test]
    fn extent_store_orphan_sweep_does_not_reapply_a_normal_delete() {
        let root = test_extent_store_root("orphan-sweep-normal-delete");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), 64 * 1024).expect("engine");
        let payload = vec![0x5au8; 2048];
        let sealed = fill_first_segment(&engine, payload.len());
        assert!(sealed.len() >= 2, "sealed segment should hold A and B");
        let keep = sealed[0].clone();
        let deleted = sealed[1].clone();
        let keep_decoded = ExtentStoreLocator::decode(&keep).expect("decode A");
        assert!(engine.delete(&deleted).expect("normal delete of B"));
        let mut live = ExtentStoreLiveIndex::default();
        assert!(live.insert_locator(&keep));
        let stats = engine.orphan_sweep(&live, 4, orphan_sweep_cutoff());
        assert_eq!(stats.unlinked_segments, 0);
        // A stays referenced and B was already deleted, so neither is reclaimed.
        assert_eq!(stats.reclaimed_records as usize, sealed.len() - 2);
        assert!(engine.maintenance_stats().live_bytes > 0);
        let got = engine
            .get(&keep, payload.len() as u64)
            .expect("read A")
            .expect("A should remain");
        assert_eq!(got, payload);
        let segment_path = root
            .path()
            .join("segments")
            .join(format!("{:016x}.seg", keep_decoded.segment_id));
        assert!(
            segment_path.exists(),
            "segment still referenced by A must stay on disk"
        );
    }

    #[test]
    fn extent_store_orphan_sweep_does_not_decrement_packed_live_count_twice() {
        let root = test_extent_store_root("orphan-sweep-packed-delete");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), 256 * 1024).expect("engine");
        let kept_payload = vec![0x33u8; 256];
        let deleted_payload = vec![0x44u8; 256];
        let writes = [
            ExtentStoreWrite {
                logical_locator: "kv/packed/keep",
                payload: kept_payload.as_slice(),
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "kv/packed/delete",
                payload: deleted_payload.as_slice(),
                checksum: None,
            },
        ];
        let locators = engine.put_batch(&writes);
        let keep = locators[0].as_ref().expect("packed keep").clone();
        let deleted = locators[1].as_ref().expect("packed delete").clone();
        let keep_decoded = ExtentStoreLocator::decode(&keep).expect("decode keep");
        let deleted_decoded = ExtentStoreLocator::decode(&deleted).expect("decode delete");
        assert_eq!(keep_decoded.segment_id, deleted_decoded.segment_id);
        assert_eq!(keep_decoded.offset, deleted_decoded.offset);
        {
            let mut inner = engine.inner.lock();
            inner.active_segment_id = keep_decoded.segment_id.saturating_add(1);
            inner.active_offset = 0;
        }
        assert!(engine.delete(&deleted).expect("normal packed delete"));
        assert_eq!(packed_live_count(&engine, &keep_decoded), 1);
        let mut live = ExtentStoreLiveIndex::default();
        assert!(live.insert_locator(&keep));
        let stats = engine.orphan_sweep(&live, 4, orphan_sweep_cutoff());
        assert_eq!(stats.reclaimed_records, 0);
        assert_eq!(stats.unlinked_segments, 0);
        assert_eq!(packed_live_count(&engine, &keep_decoded), 1);
        let got = engine
            .get(&keep, kept_payload.len() as u64)
            .expect("read packed entry")
            .expect("referenced packed entry should remain");
        assert_eq!(got, kept_payload);
    }

    fn packed_live_count(engine: &ExtentStoreEngine, locator: &ExtentStoreLocator) -> u32 {
        let inner = engine.inner.lock();
        inner
            .segments
            .get(&locator.segment_id)
            .expect("packed segment")
            .packed_blocks
            .get(&(locator.offset, locator.record_len))
            .expect("packed block")
            .live_count
    }

    #[test]
    fn parse_locator_hex_valid_values() {
        assert_eq!(parse_locator_hex(Some("0"), "f").unwrap(), 0);
        assert_eq!(parse_locator_hex(Some("ff"), "f").unwrap(), 255);
        assert_eq!(parse_locator_hex(Some("1000"), "f").unwrap(), 4096);
        assert_eq!(
            parse_locator_hex(Some("ffffffffffffffff"), "f").unwrap(),
            u64::MAX
        );
    }

    #[test]
    fn packed_batch_read_submits_multiple_disjoint_blocks_in_single_worker_batch() {
        let root = test_extent_store_root("packed-batch-single-worker-submit");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 1024)
                .expect("engine should start");

        let mut locators = Vec::new();
        let mut expected_payloads = Vec::new();
        let spacer_payload =
            vec![0x99u8; (EXTENT_STORE_PACKED_BLOCK_MAX_PAYLOAD_BYTES + 4096) as usize];

        for group in 0..8usize {
            let first = vec![(group as u8).wrapping_mul(17).wrapping_add(1); 1024];
            let second = vec![(group as u8).wrapping_mul(17).wrapping_add(2); 1536];
            let writes = [
                ExtentStoreWrite {
                    logical_locator: &format!("packed/group-{group}/a"),
                    payload: first.as_slice(),
                    checksum: None,
                },
                ExtentStoreWrite {
                    logical_locator: &format!("packed/group-{group}/b"),
                    payload: second.as_slice(),
                    checksum: None,
                },
            ];
            let group_locators = engine
                .put_batch(&writes)
                .into_iter()
                .map(|result| result.expect("packed write should succeed"))
                .collect::<Vec<_>>();
            locators.extend(group_locators);
            expected_payloads.push(first);
            expected_payloads.push(second);
            // Insert a large record between packed blocks so they cannot coalesce into one span.
            engine
                .put(&format!("packed/spacer-{group}"), &spacer_payload)
                .expect("spacer write should succeed");
        }

        let mut dsts = expected_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut reads = locators
            .iter()
            .zip(expected_payloads.iter())
            .zip(dsts.iter_mut())
            .map(|((locator, payload), dst)| ExtentStoreRead {
                locator: locator.as_str(),
                expected_len: payload.len() as u64,
                dst: dst.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        let before = engine.io_stats();
        let results = engine.get_batch_into(&mut reads);
        let delta = engine.io_stats().delta_since(before);

        for (index, result) in results.iter().enumerate() {
            assert_eq!(
                *result.as_ref().expect("packed read should succeed"),
                Some(expected_payloads[index].len())
            );
            assert_eq!(dsts[index], expected_payloads[index]);
        }
        assert_eq!(delta.coalesced_read_groups, 8);
        if matches!(&engine.io, ExtentStoreIo::WorkerPair(_)) && iouring_reads_enabled() {
            assert_eq!(delta.worker_read_batches, 1);
            assert_eq!(delta.worker_read_batch_ops, 8);
        }
    }

    #[test]
    fn mixed_packed_and_unpacked_batch_read_batches_fallback_reads() {
        let root = test_extent_store_root("mixed-packed-unpacked-batch");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 1024)
                .expect("engine should start");

        let mut locators = Vec::new();
        let mut expected_payloads = Vec::new();

        let small_a = vec![0x11u8; 1024];
        let small_b = vec![0x22u8; 1024];
        let packed_writes = [
            ExtentStoreWrite {
                logical_locator: "mixed/packed/a",
                payload: small_a.as_slice(),
                checksum: None,
            },
            ExtentStoreWrite {
                logical_locator: "mixed/packed/b",
                payload: small_b.as_slice(),
                checksum: None,
            },
        ];
        for locator in engine.put_batch(&packed_writes) {
            locators.push(locator.expect("packed write should succeed"));
        }
        expected_payloads.push(small_a);
        expected_payloads.push(small_b);

        let mut contiguous_locators = locators.clone();
        let mut contiguous_expected = expected_payloads.clone();
        for i in 0..8usize {
            let payload = vec![0x40u8.wrapping_add(i as u8); 20 * 1024 + 13];
            let locator = engine
                .put(&format!("mixed/contiguous/{i}"), &payload)
                .expect("contiguous large write should succeed");
            contiguous_locators.push(locator);
            contiguous_expected.push(payload);
        }

        let mut contiguous_dsts = contiguous_expected
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut contiguous_reads = contiguous_locators
            .iter()
            .zip(contiguous_expected.iter())
            .zip(contiguous_dsts.iter_mut())
            .map(|((locator, payload), dst)| ExtentStoreRead {
                locator: locator.as_str(),
                expected_len: payload.len() as u64,
                dst: dst.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        // Warm the direct-scratch fixed-buffer pool so RegisterBuffer ops do not
        // skew steady-state worker_read_batches assertions.
        let warmup_contiguous = engine.get_batch_into(&mut contiguous_reads);
        for (index, result) in warmup_contiguous.iter().enumerate() {
            assert_eq!(
                *result
                    .as_ref()
                    .expect("contiguous warmup read should succeed"),
                Some(contiguous_expected[index].len())
            );
        }
        let before_contiguous = engine.io_stats();
        let contiguous_results = engine.get_batch_into(&mut contiguous_reads);
        let contiguous_delta = engine.io_stats().delta_since(before_contiguous);

        for (index, result) in contiguous_results.iter().enumerate() {
            assert_eq!(
                *result
                    .as_ref()
                    .expect("contiguous mixed batch read should succeed"),
                Some(contiguous_expected[index].len())
            );
            assert_eq!(contiguous_dsts[index], contiguous_expected[index]);
        }
        if matches!(&engine.io, ExtentStoreIo::WorkerPair(_)) && iouring_reads_enabled() {
            assert_eq!(
                contiguous_delta.worker_read_batches, 2,
                "expected 2 worker read batches (1 packed + 1 batched fallback), got {}",
                contiguous_delta.worker_read_batches
            );
            assert!(contiguous_delta.coalesced_read_groups >= 1);
        }

        // Also test disjoint unpacked reads separated by spacers so they cannot coalesce
        // into a single span and must submit all 8 fallback ops in one worker batch.
        let spacer = vec![0x88u8; 32 * 1024];
        for i in 0..8usize {
            let payload = vec![0x50u8.wrapping_add(i as u8); 80 * 1024 + 13];
            let locator = engine
                .put(&format!("mixed/disjoint/{i}"), &payload)
                .expect("disjoint large write should succeed");
            locators.push(locator);
            expected_payloads.push(payload);
            engine
                .put(&format!("mixed/disjoint-spacer/{i}"), &spacer)
                .expect("spacer write should succeed");
        }

        let mut dsts = expected_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut reads = locators
            .iter()
            .zip(expected_payloads.iter())
            .zip(dsts.iter_mut())
            .map(|((locator, payload), dst)| ExtentStoreRead {
                locator: locator.as_str(),
                expected_len: payload.len() as u64,
                dst: dst.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        let warmup_disjoint = engine.get_batch_into(&mut reads);
        for (index, result) in warmup_disjoint.iter().enumerate() {
            assert_eq!(
                *result
                    .as_ref()
                    .expect("disjoint warmup read should succeed"),
                Some(expected_payloads[index].len())
            );
        }
        let before = engine.io_stats();
        let results = engine.get_batch_into(&mut reads);
        let delta = engine.io_stats().delta_since(before);

        for (index, result) in results.iter().enumerate() {
            assert_eq!(
                *result.as_ref().expect("mixed batch read should succeed"),
                Some(expected_payloads[index].len())
            );
            assert_eq!(dsts[index], expected_payloads[index]);
        }
        assert_eq!(delta.coalesced_read_groups, 1);
        if matches!(&engine.io, ExtentStoreIo::WorkerPair(_)) && iouring_reads_enabled() {
            assert_eq!(
                delta.worker_read_batches, 2,
                "expected 2 worker read batches (1 packed + 1 batched fallback), got {}",
                delta.worker_read_batches
            );
            assert_eq!(delta.worker_read_batch_ops, 9);
            assert!(
                delta.buffered_read_ops + delta.direct_read_ops + delta.direct_scratch_read_ops
                    >= 8
            );
        }
    }

    #[test]
    fn packed_batch_read_isolates_corrupt_block_error_within_wave() {
        let root = test_extent_store_root("packed-batch-error-isolation");
        let engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 1024)
                .expect("engine should start");

        let spacer = vec![0x7au8; (EXTENT_STORE_PACKED_BLOCK_MAX_PAYLOAD_BYTES + 4096) as usize];
        let mut locators = Vec::new();
        let mut expected_payloads = Vec::new();

        for group in 0..3usize {
            let first = vec![0x20u8 + group as u8; 1024];
            let second = vec![0x30u8 + group as u8; 1024];
            let writes = [
                ExtentStoreWrite {
                    logical_locator: &format!("corrupt-wave/g{group}/a"),
                    payload: first.as_slice(),
                    checksum: None,
                },
                ExtentStoreWrite {
                    logical_locator: &format!("corrupt-wave/g{group}/b"),
                    payload: second.as_slice(),
                    checksum: None,
                },
            ];
            for locator in engine.put_batch(&writes) {
                locators.push(locator.expect("packed write should succeed"));
            }
            expected_payloads.push(first);
            expected_payloads.push(second);
            engine
                .put(&format!("corrupt-wave/spacer-{group}"), &spacer)
                .expect("spacer write should succeed");
        }

        // Corrupt the header magic of the middle packed block on disk.
        let corrupt_locator =
            ExtentStoreLocator::decode(&locators[2]).expect("middle locator should decode");
        let segment_path = root
            .path()
            .join("segments")
            .join(format!("{:016x}.seg", corrupt_locator.segment_id));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&segment_path)
            .expect("segment file should open for corruption");
        file.write_all_at(&[0xffu8; 4], corrupt_locator.offset)
            .expect("corrupting packed header should succeed");
        file.sync_data().expect("sync corrupt header");

        let mut dsts = expected_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut reads = locators
            .iter()
            .zip(expected_payloads.iter())
            .zip(dsts.iter_mut())
            .map(|((locator, payload), dst)| ExtentStoreRead {
                locator: locator.as_str(),
                expected_len: payload.len() as u64,
                dst: dst.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        let results = engine.get_batch_into(&mut reads);
        for index in [0, 1, 4, 5] {
            assert_eq!(
                *results[index]
                    .as_ref()
                    .expect("healthy packed block should succeed"),
                Some(expected_payloads[index].len())
            );
            assert_eq!(dsts[index], expected_payloads[index]);
        }
        assert!(
            results[2].is_err(),
            "corrupted packed block entry 0 must fail"
        );
        assert!(
            results[3].is_err(),
            "corrupted packed block entry 1 must fail"
        );
    }

    #[test]
    fn packed_batch_read_handles_tight_buffer_pool_budget_across_waves() {
        let root = test_extent_store_root("packed-batch-tight-pool");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 1024)
                .expect("engine should start");

        let spacer = vec![0x55u8; (EXTENT_STORE_PACKED_BLOCK_MAX_PAYLOAD_BYTES + 4096) as usize];
        let mut locators = Vec::new();
        let mut expected_payloads = Vec::new();
        let mut single_block_len = 0usize;

        for group in 0..6usize {
            let first = vec![0x60u8 + group as u8; 1024];
            let second = vec![0x70u8 + group as u8; 1024];
            let writes = [
                ExtentStoreWrite {
                    logical_locator: &format!("tight-pool/g{group}/a"),
                    payload: first.as_slice(),
                    checksum: None,
                },
                ExtentStoreWrite {
                    logical_locator: &format!("tight-pool/g{group}/b"),
                    payload: second.as_slice(),
                    checksum: None,
                },
            ];
            for locator in engine.put_batch(&writes) {
                let locator = locator.expect("packed write should succeed");
                single_block_len = single_block_len.max(
                    ExtentStoreLocator::decode(&locator)
                        .expect("locator should decode")
                        .record_len as usize,
                );
                locators.push(locator);
            }
            expected_payloads.push(first);
            expected_payloads.push(second);
            engine
                .put(&format!("tight-pool/spacer-{group}"), &spacer)
                .expect("spacer write should succeed");
        }

        // Constrain the buffer pool to fit only a single packed block at a time.
        engine.buffer_pool = std::sync::Arc::new(ExtentStoreBufferPool::new_with_max_bytes(
            engine.io_counters.clone(),
            single_block_len,
        ));

        let mut dsts = expected_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut reads = locators
            .iter()
            .zip(expected_payloads.iter())
            .zip(dsts.iter_mut())
            .map(|((locator, payload), dst)| ExtentStoreRead {
                locator: locator.as_str(),
                expected_len: payload.len() as u64,
                dst: dst.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        let results = engine.get_batch_into(&mut reads);
        for (index, result) in results.iter().enumerate() {
            assert_eq!(
                *result
                    .as_ref()
                    .expect("tight-pool packed read should succeed across waves"),
                Some(expected_payloads[index].len())
            );
            assert_eq!(dsts[index], expected_payloads[index]);
        }
    }

    #[test]
    fn mixed_batch_read_works_under_blocking_io_and_parallel_buffered_pool() {
        let root = test_extent_store_root("mixed-blocking-and-parallel-pool");
        let mut engine =
            ExtentStoreEngine::new_with_segment_size(root.path(), EXTENT_STORE_ALIGNMENT * 1024)
                .expect("engine should start");
        engine.io = ExtentStoreIo::Blocking(Mutex::new(ExtentStoreBlockingIo));

        let small_a = vec![0xa1u8; 1024];
        let small_b = vec![0xb2u8; 1024];
        let mut locators = engine
            .put_batch(&[
                ExtentStoreWrite {
                    logical_locator: "blocking-mixed/packed/a",
                    payload: small_a.as_slice(),
                    checksum: None,
                },
                ExtentStoreWrite {
                    logical_locator: "blocking-mixed/packed/b",
                    payload: small_b.as_slice(),
                    checksum: None,
                },
            ])
            .into_iter()
            .map(|r| r.expect("packed write should succeed"))
            .collect::<Vec<_>>();
        let mut expected_payloads = vec![small_a, small_b];
        for i in 0..4usize {
            let payload = vec![0xc0u8 + i as u8; 20 * 1024 + 7];
            locators.push(
                engine
                    .put(&format!("blocking-mixed/large/{i}"), &payload)
                    .expect("large write should succeed"),
            );
            expected_payloads.push(payload);
        }

        let mut dsts = expected_payloads
            .iter()
            .map(|payload| vec![0u8; payload.len()])
            .collect::<Vec<_>>();
        let mut reads = locators
            .iter()
            .zip(expected_payloads.iter())
            .zip(dsts.iter_mut())
            .map(|((locator, payload), dst)| ExtentStoreRead {
                locator: locator.as_str(),
                expected_len: payload.len() as u64,
                dst: dst.as_mut_slice(),
                allow_intermediate_buffer: true,
                allow_padded_direct_read: false,
            })
            .collect::<Vec<_>>();

        let results = engine.get_batch_into(&mut reads);
        for (index, result) in results.iter().enumerate() {
            assert_eq!(
                *result.as_ref().expect("blocking mixed read should succeed"),
                Some(expected_payloads[index].len())
            );
            assert_eq!(dsts[index], expected_payloads[index]);
        }

        // Also exercise parallel buffered pool raw batch read directly.
        let pool = ExtentStoreParallelBufferedReadPool {
            workers: (0..2)
                .map(ExtentStoreParallelBufferedReadWorker::new)
                .collect(),
        };
        let mut raw_dsts = vec![vec![0u8; 20 * 1024 + 7]; 4];
        let decoded_large = locators[2..]
            .iter()
            .map(|loc| ExtentStoreLocator::decode(loc).expect("decode large"))
            .collect::<Vec<_>>();
        let files = {
            let inner = engine.inner.lock();
            decoded_large
                .iter()
                .map(|loc| inner.segments.get(&loc.segment_id).unwrap().file.clone())
                .collect::<Vec<_>>()
        };
        let mut raw_ops = decoded_large
            .iter()
            .zip(files.iter())
            .zip(raw_dsts.iter_mut())
            .map(|((loc, file), dst)| ExtentStoreRawRead {
                file,
                fixed_file_key: ExtentStoreFixedFileKey::for_buffered(loc.segment_id),
                is_direct: false,
                offset: loc.offset + loc.value_offset,
                dst: dst.as_mut_slice(),
            })
            .collect::<Vec<_>>();
        let raw_results = pool.read_raw_batch(&mut raw_ops);
        for (i, result) in raw_results.into_iter().enumerate() {
            result.expect("parallel raw buffered read should succeed");
            assert_eq!(raw_dsts[i], expected_payloads[2 + i]);
        }
    }
}
