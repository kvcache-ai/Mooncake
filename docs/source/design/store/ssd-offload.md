# SSD Offload Design

## Overview

Mooncake Store supports offloading KV cache objects from distributed memory to local SSD (and, via `DistributedStorageBackend`, to object storage). This extends the effective cache capacity beyond DRAM limits at lower cost, while preserving the performance characteristics of the hot path through zero-copy RDMA-based memory transfers.

SSD offload is implemented as a background subsystem within the **real client** process. It is transparent to the application: when `--enable_offload=true` is set on the master, objects with a DRAM replica on an offload-enabled client are queued for asynchronous disk persistence (eagerly at `PutEnd` by default, or on memory eviction when `--offload_on_evict=true`), and a `Get` that finds no memory replica automatically falls back to reading from SSD.

For multi-turn conversation benchmark results, see [Mooncake SSD Offload Benchmark](../../performance/mooncake/ssd-offload-benchmark-results.md).

---

## Architecture

```
┌───────────────────────────────────────────────────────────────────┐
│                    Application (vLLM, SGLang, etc.)               │
└───────────────────────────────┬───────────────────────────────────┘
                                │ MooncakeDistributedStore API
                                ▼
┌───────────────────────────────────────────────────────────────────┐
│                           Real Client                             │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │                        FileStorage                          │  │
│  │  ┌────────────┐  ┌──────────────────────────────────┐       │  │
│  │  │  Heartbeat │  │     ClientBuffer (staging)       │       │  │
│  │  │   Thread   │  └──────────────────────────────────┘       │  │
│  │  └─────┬──────┘                                             │  │
│  │        │ offload / load / promotion / watermark eviction    │  │
│  │        ▼                                                    │  │
│  │  ┌───────────────────────────────────────────────────────┐  │  │
│  │  │               StorageBackendInterface                 │  │  │
│  │  │ ┌──────┐ ┌──────────┐ ┌────────┐ ┌──────┐ ┌─────────┐ │  │  │
│  │  │ │Bucket│ │FilePerKey│ │Offset  │ │NVMe  │ │Distrib. │ │  │  │
│  │  │ │      │ │          │ │Alloc.  │ │KV    │ │Storage  │ │  │  │
│  │  │ └──────┘ └──────────┘ └────────┘ └──────┘ └─────────┘ │  │  │
│  │  └───────────────────────────────────────────────────────┘  │  │
│  └─────────────────────────────────────────────────────────────┘  │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐  │
│  │              In-memory distributed KV cache                 │  │
│  │                  (Transfer Engine / RDMA)                   │  │
│  └─────────────────────────────────────────────────────────────┘  │
└───────────────────────────────────────────────────────────────────┘
                                │
             Local SSD / NVMe (or Object Storage / DFS)
```

The key components are:

- **FileStorage**: The top-level coordinator. It owns the storage backend, a staging buffer (`ClientBuffer`), and background threads for heartbeating and buffer garbage collection.
- **StorageBackendInterface**: An abstract interface implemented by five backends (`StorageBackendType`): `BucketStorageBackend` (`kBucket`, default), `StorageBackendAdaptor` (`kFilePerKey`), `OffsetAllocatorStorageBackend` (`kOffsetAllocator`), `NvmeKvStorageBackend` (`kNvmeKv`; see [NVMe KV Storage Backend](nvme-kv-backend.md)), and `DistributedStorageBackend` (`kDistributed`, selecting `posix`, `hf3fs` when built with `USE_3FS`, `oss`/`s3` when built with libcurl and OpenSSL adapter support, or `kvcs-lowlevel`). Within `DistributedStorageBackend`, `posix`, `hf3fs`, and `kvcs-lowlevel` run in `DFS` mode (`FileStorage::Init()` skips `LOCAL_DISK` mounting and the offload heartbeat), whereas `oss` and `s3` run under the `LOCAL_DISK` offload model (see [OSS Backend](oss-backend.md) and [Object Storage Offload](../../deployment/object-storage-offload.md)).
- **Heartbeat thread**: Periodically contacts the master to fetch queued offload tasks, writes them to SSD, notifies the master of completion, drives best-effort L2→L1 promotions, and runs proactive disk-watermark eviction when enabled.
- **ClientBuffer**: A pre-registered, `O_DIRECT`-aligned staging area used for zero-copy reads from SSD back into application memory.

---

## Data Flow

### Offload (memory → SSD)

Offload is split into two stages: **task enqueueing on the master** and **asynchronous persistence by the heartbeat thread inside `FileStorage`**. No synchronous disk I/O occurs on the application write path.

Master offload flags default to `--enable_offload=false` and `--offload_on_evict=false`:

- **Eager at `PutEnd` (default when `--enable_offload=true`)**: When `PutEnd` completes an object that has a DRAM replica on an offload-enabled client, the master calls `PushOffloadingQueue` to enqueue an offload task for that owner.
- **Deferred until memory eviction (`--offload_on_evict=true`)**: `PutEnd` skips enqueueing; instead, `OffloadingReclaimer` queues objects selected by memory eviction. Do not combine `--offload_on_evict=true` with `--enable_oplog=true`, because memory eviction prioritizes `OpLogReclaimer` over `OffloadingReclaimer`, leaving both normal offload enqueue paths inactive.

```
Heartbeat Thread                                     Master                     Local Memory Segment
      │                                                │                                  │
      │─ OffloadObjectHB ─────────────────────────────▶│                                  │
      │◀─ [OffloadTaskItem] ───────────────────────────│  (queued at PutEnd or            │
      │                                                │   memory eviction)               │
      │                                                │                                  │
      │─ BatchQueryReadOnly(keys) ────────────────────▶│                                  │
      │◀─ {key→Slice} ─────────────────────────────────│                                  │
      │                                                │                                  │
      │  [PrepareEviction: select buckets and keep pending keys readable]                 │
      │─ BatchEvictLocalDiskBuckets(keys, ends) ─────▶│  (one decision per bucket)      │
      │  [FinalizeEviction: delete evicted files]                                         │
      │                                                │                                  │
      │  BatchOffload(slices) ← read slices ──────────────────────────────────────────────│
      │  → StorageBackend → SSD                        │                                  │
      │                                                │                                  │
      │─ NotifyOffloadSuccess(keys, metadata) ────────▶│                                  │
      │                                                │  (master adds LOCAL_DISK         │
      │                                                │   replica to object entry)       │
```

Step by step:

1. **Heartbeat**: The heartbeat timer calls `client_->OffloadObjectHeartbeat(enable_offloading_, offloading_objects)` after each regular or adaptive wait. The master returns a list of `OffloadTaskItem` entries (`{tenant_id, key, size}`) queued for this client. After a tick that stored work, including a successful managed-weight `OffloadStream` write, the client re-polls immediately and then every `MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS` for one `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` period. A tick that only deferred work keeps the current cadence: the next busy poll during a busy burst, otherwise the regular interval. A failed heartbeat ends the busy window and returns to the regular maintenance deadline. Idle clients return to the regular interval. Fast ticks handle offload only; promotion, reclaim, and disk-watermark maintenance retain the regular cadence.
2. **Read slices from memory**: `FileStorage::OffloadObjects` groups the keys into buckets (for `BucketStorageBackend`) and calls `BatchQuerySegmentSlices` to obtain `{key → Slice}` metadata via `client_->BatchQueryReadOnly` (without extending read leases) and read slice payloads from the local memory segment.
3. **Write-time eviction** (when enabled and capacity is reached). Before writing, the backend asks the master to remove the selected `LOCAL_DISK` replicas and frees only the approved storage. The bucket protocol below also applies to watermark eviction.
4. **Write to SSD**: `StorageBackend::BatchOffload` serializes and writes the key-value data to disk.
5. **Notify master**: On success, `complete_handler` calls `client_->NotifyOffloadSuccess(keys, metadatas)`. The master adds a `LOCAL_DISK` replica entry (carrying the real client's RPC address as `transport_endpoint`) to the object's replica list.

The heartbeat loop also coordinates two additional lifecycle paths:

- **L2→L1 promotion**: After offload work, `FileStorage::Heartbeat()` calls `ProcessPromotionTasks()` to promote hot SSD-only objects back into DRAM on a best-effort basis; see [SSD Prefetch and Promotion](ssd-prefetch.md).
- **Master restart recovery**: If `OffloadObjectHeartbeat` receives `SEGMENT_NOT_FOUND`, `FileStorage` re-mounts its `LOCAL_DISK` segment, re-reports configured SSD capacity, and launches an asynchronous `ScanMeta` rescan (`ReRegisterOffloadedObjects`) to restore master metadata.

### Load (SSD → memory)

The default load path involves three parties: the **requesting client**, the **target client** that holds the SSD data, and the **Transfer Engine** for data movement.

```
Requesting Client                                   Target Client                 Master
        │                                                 │                          │
        │─ BatchGet(keys) ──────────────────────────────────────────────────────────▶│
        │◀─ QueryResult {replicas: [LOCAL_DISK(rpc_addr)]} ──────────────────────────│
        │                                                 │                          │
        │  (no memory replica available)                  │                          │
        │─ batch_get_offload_object(keys, sizes) ────────▶│                          │
        │                                                 │                          │
        │                                       FileStorage::BatchGet                │
        │                                       → StorageBackend::BatchLoad          │
        │                                       → read from SSD into ClientBuffer    │
        │                                                 │                          │
        │◀─ BatchGetOffloadObjectResponse ────────────────│                          │
        │   {batch_id, pointers[], transfer_engine_addr,  │                          │
        │    gc_ttl_ms}                                   │                          │
        │                                                 │                          │
        │─ Transfer Engine: BatchGetOffloadObject ───────▶│                          │
        │   (RDMA/TCP: pull data from ClientBuffer        │                          │
        │    into app memory)                             │                          │
        │◀─ done ─────────────────────────────────────────│                          │
        │                                                 │                          │
        │─ release_offload_buffer(batch_id) ─────────────▶│                          │
        │                                                 │ (free ClientBuffer slot) │
```

For a same-process GPU destination, `FileStorage` reads into a quota-bounded pinned restore arena and submits H2D copies to the caller's GPU slices. Tensor ranges use a source offset, avoiding another CPU staging allocation. This path requires local memcpy and a pinned quota; CPU and remote restores are unchanged.

Step by step:

1. **Query master**: The requesting client calls `client_->BatchGet(keys, ...)` to query the master for replica locations. If the object has been offloaded, the master returns a `LOCAL_DISK` replica descriptor containing the target client's RPC address (`transport_endpoint`).
2. **Select the owner path**: For a different process, the requesting client calls `batch_get_offload_object(keys, sizes)` on the target client identified by `transport_endpoint`. For a same-process GPU restore with pinned quota and local memcpy enabled, it calls the local `FileStorage::BatchGetLocal` path.
3. **Response with buffer pointers**: Remote requests receive pointers within `ClientBuffer`, plus a `batch_id`, Transfer Engine address, and buffer lease TTL. The local path receives pointers within the pinned restore arena and keeps their allocation owner in the requesting process.
4. **Transfer data**: Remote restores use the Transfer Engine (RDMA or TCP). The same-process pinned branch submits H2D copies from the local restore arena and supports per-object source offsets for tensor payloads.
5. **Release buffer**: Remote restores call `release_offload_buffer(batch_id)` and retain TTL GC as a failure fallback. A same-process allocation is held by an RAII owner through the synchronous H2D operation and released automatically on success or failure; it is never published in the remote batch map.

`get_buffer()` and `batch_get_buffer()` prefer memory replicas. If a memory
transfer fails with `TRANSFER_FAIL`, they refresh the query and try a complete,
same-sized `LOCAL_DISK` replica with a fresh lease, using the existing SSD
checksum and lease checks. This fallback preserves the memory replica's route, so an
owner that recovers can serve subsequent reads. It starts after the memory
transfer has failed or timed out; it does not shorten the transport timeout.
While the master still advertises an unreachable memory replica, each later
read may repeat that timeout before falling back to SSD. Batch reads refresh
failed keys together, querying each distinct key once.

`MOONCAKE_OFFLOAD_READ_IO_THREADS` configures the per-client offload read RPC
worker pool size (default `clamp(hardware_concurrency, 8, 32)`, valid range
1–128), initialized lazily on first offload read RPC
(`batch_get_offload_object`, `batch_get_offload_object_ranges`). Replica
existence/eviction checks (`verify_disk_replica`) run on a separate lazy
2-thread pool so slow Master RPCs cannot starve SSD data reads. Both pools
replace the detached, process-wide `coro_io` global block pool with
per-client `asio::io_context` worker pools whose queued work is drained and
joined before `FileStorage::Shutdown()`.

### Failed-Disk Tier Fencing

When a local SSD fails at runtime, `FileStorage` can fence the client's `LOCAL_DISK` tier so the master stops routing reads or offload work to the dead disk. Currently, only `BucketStorageBackend` wires disk I/O errors into `NotifyDiskError`.

- **Error classification (`FileStorage::ClassifyDiskErrno`)**:
  - `kFence` (`ENODEV`, `ENXIO`, `EROFS`, `ESHUTDOWN`): immediately fences the disk tier.
  - `kCheckFilesystem` (`EIO`, `EUCLEAN`, `EBADMSG`, `ENODATA`, `EREMOTEIO`, `EILSEQ`, `ETIMEDOUT`, `ENOLINK`): probes every configured disk root (calling `syncfs` when needed followed by `fstat`/`stat`) and fences only if a root reports a non-ignored filesystem error.
  - `kIgnore` (including `ENOSPC` and other non-fatal errors): does not fence.
- **Fence transition (`ApplyDiskFence`)**: `FileStorage` disables `enable_offloading_`, sets `draining_ = true`, clears carried-over ungrouped objects and NACKs deferred offload tasks so source DRAM replicas are not pinned until TTL expiry, fails disk reads with `FILE_READ_FAIL`, and retries `UnmountLocalDiskSegment` on subsequent heartbeats until the master removes the client's `LOCAL_DISK` replicas.

---

## Storage Backends

### BucketStorageBackend (default)

Objects are grouped into **buckets** before being written to disk. Each bucket produces two files named with a pure decimal integer ID (`<bucket_id>.bucket` and `<bucket_id>.meta`):

- **`<bucket_id>.bucket`** — binary data file containing serialized key-value records
- **`<bucket_id>.meta`** — metadata file describing the keys and byte offsets within the data file

Bucket IDs are monotonically increasing integers generated by `BucketIdGenerator` from a shifted timestamp mixed with `getpid() & SEQUENCE_MASK` (`SEQUENCE_BITS = 12`, so PIDs alias mod 4096), so `buckets_` (a `std::map<int64_t, BucketMetadata>`) is ordered by creation time. The PID salt only narrows the collision window; exclusive directory locking (`flock`) and `O_EXCL` on bucket creation remain the load-bearing guards.

For a **multi-disk layout**, set `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` to a comma-separated list of directories. `BucketStorageBackend` maintains an independent `DiskState` per disk (quota, physical usage cache, `fifo_index`, and `lru_index`). `PrepareEviction` tries eligible disks in round-robin order when reserving space for a write.

**Grouping and carryover (`GroupOffloadingKeysByBucket`)**: Objects are accumulated into a bucket until either `bucket_size_limit` (default 256 MB) or `bucket_keys_limit` (default 500) is reached. Objects in an underfilled tail are held in `ungrouped_offloading_objects_`, while `FileStorage` retains their `OffloadTaskItem` state across heartbeats in `deferred_task_by_storage_key_`:

- On a subsequent heartbeat with **no new tasks**, `OffloadObjects` still runs and `GroupOffloadingKeysByBucket` (`replaying_complete_carryover`) forms a bucket from the carried-over objects so they are written even if below the bucket limits.
- When **new tasks arrive**, carried-over objects are merged into the first bucket; if a new underfilled tail remains and `MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS=0` (default), that tail continues to defer.
- Set `MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS=1` before starting a client to flush the final partial bucket in the **same** offload cycle instead of deferring it to the next heartbeat. Smaller buckets can increase file and metadata overhead and reduce write efficiency, and this setting does not guarantee persistence if the write itself fails.

`FileStorage::OffloadObjects` passes `AllocateOffloadingBuckets` the order in which `OffloadObjectHeartbeat` returned the tasks, and the grouping packs keys in that order after the ungrouped tail carried from the previous heartbeat, so consecutive keys share a bucket even across a heartbeat boundary. The master's offload queue (`LocalSsdTaskDispatcher`) is a hash map, so by default that order is hash order and a bucket holds an arbitrary subset of what was queued for the client in one heartbeat. With `--offload_ordered_buckets=true` on the master, the heartbeat returns the tasks in enqueue order instead: each queued task takes the next value of a per-client sequence number, and the take sorts by it (a removed task is skipped; one queued again is a new enqueue and goes last). Only bucket membership follows the order: `BuildBucket` lays out a bucket's objects as before. See {ref}`Ordered bucket packing <ssd-offload-ordered-buckets>`.

**Aligned direct writes (`O_DIRECT`)**: Set `MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=aligned` to write bucket data files with `O_DIRECT` instead of through the page cache. Each object then takes whole 4 KiB blocks: zeros and the key, ending on a block boundary, then the value padded with zeros to a block boundary. The metadata offset still points at the key, so readers find the value at `offset + key_size` as before, and the logical sizes in the metadata exclude the padding. When every slice of a value starts on a 4 KiB boundary and every slice but the last is a 4 KiB multiple, its whole blocks are written from the caller's buffers; the key blocks, the last partial block of each value, and values with other slices are copied into an aligned per-thread buffer first. The writes go out with `pwritev`, at most `IOV_MAX` iovecs each, and `fdatasync` and the `.meta` write follow as before. If the file system rejects `O_DIRECT`, or its direct I/O alignment exceeds 4 KiB, the same aligned writes go through the page cache. If a write fails with `EFAULT` because the kernel cannot pin the caller's buffers for `O_DIRECT` (as with USM, FabricMem, `ubshmem`, or external segments), the bucket is copied into heap memory and written once more, and every later aligned direct bucket copies all of its values into the per-thread buffer, which then grows to one padded bucket per writer thread. A bucket built that way is not retried if its write fails with `EFAULT` again. A bucket being written reserves its padded size, which the `max_total_size`, free-space, and `max_physical_bytes` checks see; once it is written, the total size and the space an evicted bucket is expected to free count only keys and values, and so does `bucket_size_limit`. Offloaded data does not stay in the page cache, so reads of freshly offloaded objects go to the device.

**In-flight read tracking**: A `BucketReadGuard` RAII object increments `BucketMetadata::inflight_reads_` on construction and decrements it on destruction. This allows safe deletion of bucket files even when concurrent reads are in progress.

**Ownership contract (`storage_path`)**: `BucketStorageBackend` enforces **one live client per disk directory**. `BucketStorageBackend::Init()` opens `.mooncake_local_disk.lock` in each configured directory and takes a non-blocking exclusive `flock`; a second live client fails `Init()` immediately with an actionable error (`storage_path already held by another live client … use standalone store or per-client directories`). Do not delete the lock file while a client is running — that releases the `flock` for other processes. `flock` is only meaningful on local filesystems (NFS and similar may not honor exclusive locks the same way).

### StorageBackendAdaptor (FilePerKey)

Each object is stored as an individual file. The file path is derived from the key via a two-level hash-sharded directory structure to avoid large flat directories. This backend is simple and easy to inspect but does not scale well to millions of objects.

### OffsetAllocatorStorageBackend

A single pre-allocated file (`kv_cache.data`) is shared by all objects. Space within the file is managed by an `OffsetAllocator`. Metadata is sharded across 1024 independent maps to reduce lock contention under high concurrency. Records follow the layout `[key_len: u32 | value_len: u32 | seq: u64 | flags: u32 | crc32: u32 | key | zero padding | value]`. The value region always starts at a 4 KiB boundary within the record (padding is a pure function of `key_len`) so that DMA writers (e.g. GDS/cuFile) can use aligned file offsets. `seq` is a monotonic stamp used by restart recovery to drop post-checkpoint writes; `crc32` is a CRC-32C over header prefix + key + value and is present only when `flags & kFlagHasCrc` (see `enable_record_crc` in `OffsetAllocatorBackendConfig`). See [Eviction](#eviction) for write-time FIFO eviction and [Metadata Recovery on Restart](#metadata-recovery-on-restart) for persistence modes.

### Other Backends

- **NvmeKvStorageBackend (`nvme_kv_storage_backend`)**: Writes directly to an NVMe KV namespace; see [NVMe KV Storage Backend](nvme-kv-backend.md).
- **DistributedStorageBackend (`distributed_storage_backend`)**: Routes `LOCAL_DISK` offload to object storage when configured with `oss` or `s3` (see [OSS Backend](oss-backend.md) and [Object Storage Offload](../../deployment/object-storage-offload.md)), or runs in `DFS` mode for `posix`, `hf3fs`, and `kvcs-lowlevel` (skipping `LOCAL_DISK` offload).

---

## Eviction

### Write-time quota eviction

#### BucketStorageBackend

`BucketBackendConfig` and `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY` default to **`lru`**. Supported values are `lru`, `fifo`, and `none`.

- **Per-disk logical quota**: Each configured disk has its own `DiskState::max_total_size`, set from `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST` (one entry per disk) or falling back to scalar `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE`. When the effective policy is `lru` or `fifo` and a disk's configured quota is `<= 0`, `Init()` automatically sets that disk's quota to **90% of its filesystem capacity**. Setting `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=none` disables write-time eviction and skips this 90% auto-quota.
- **Per-disk candidate selection**: Eviction runs at **whole-bucket** granularity against the target disk's index, skipping buckets whose master notification is still pending (`offload_notification_pending_`):

| Policy | Candidate selection (per disk) |
|--------|--------------------------------|
| `FIFO` | `disk.fifo_index.begin()`, ordered by `{fifo_seq_, bucket_id}` on that disk |
| `LRU` (default) | `disk.lru_index`, ordered by `{last_access_ns_, bucket_id}` on that disk |

`last_access_ns_` is an atomic `int64_t` initialized to `steady_clock::now()` when a new bucket is committed and updated on every `BatchLoad` with relaxed ordering. Buckets recovered from disk on startup start with `last_access_ns_ == 0`, so unread recovered buckets are evicted before newly written or recently read buckets under LRU. `fifo_seq_` is a monotonic per-disk counter seeded from `bucket_id` on startup recovery, incremented on new bucket commits, and advanced on restore when the master refuses eviction of a protected or busy bucket (`OBJECT_HAS_LEASE` or `UNAVAILABLE_IN_CURRENT_STATUS`).

- **Physical disk cap (`MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES`)**: A disk's `total_size_` is a *logical* per-instance byte counter (incremented on bucket write, decremented by the bucket's logical size on whole-bucket eviction), so it ignores filesystem block rounding. `MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES` (default `0` = disabled) adds a hard cap on real on-disk usage per disk directory, measured by `ActualDiskBytesUsedLocked()`:
  - Scans the disk's `storage_path` with `std::filesystem::recursive_directory_iterator` and sums `stat.st_blocks * 512` (matching `du` and Kubernetes `emptyDir` `sizeLimit`, including block rounding and excluding sparse holes). Because `BucketStorageBackend` enforces one live client per directory via `flock`, each rank uses its own directory (or disk) and the physical cap bounds that rank's footprint.
  - Cached for `MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS` (default 500 ms; `<= 0` re-scans on every check), snapshotted once per `PrepareEviction` call under the metadata lock, and invalidated by `FinalizeEviction` after file deletion.
  - Fails closed on scan or open errors (reports the cap as reached without caching a partial total).
  - Independent of the logical quota; when both are set, a write must satisfy both and eviction continues until projected post-eviction usage is under both limits.

#### OffsetAllocatorStorageBackend

`OffsetAllocatorStorageBackend` supports opt-in write-time FIFO eviction when `MOONCAKE_OFFSET_EVICTION_POLICY=fifo` (default `none`, under which writes fail once capacity is full). When byte or key usage crosses `MOONCAKE_OFFSET_HIGH_RATIO` (default `0.90`), it evicts oldest records in FIFO order down toward `MOONCAKE_OFFSET_LOW_RATIO` (default `0.80`). Even when usage is below the high watermarks, a failed allocation (for example, due to fragmentation) can trigger fallback FIFO eviction and a retry. `MOONCAKE_OFFSET_MAX_EVICT_PER_OFFLOAD` (default `4096`) limits the number of records selected per eviction pass. It notifies the master via `BatchEvictDiskReplica` before freeing the evicted extents. This path is separate from proactive disk-watermark eviction, which is a no-op for `OffsetAllocatorStorageBackend`.

### Proactive disk-watermark eviction

On regular heartbeat ticks, `FileStorage::Heartbeat()` calls the backend-level proactive disk watermark path when `MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION=true`. The high watermark decides when eviction starts and the low watermark decides the target usage after eviction. This path is independent of write admission, so disk usage can move back toward the low watermark even when no new write arrives.

| Backend | Candidate source |
|---------|------------------|
| `BucketStorageBackend` | The configured per-disk bucket eviction policy (`FIFO` or `LRU`) |
| `StorageBackendAdaptor` | The FIFO file queue rebuilt by `StorageBackend::Init()`; `ScanMeta()` restores object keys for recovered files |
| `OffsetAllocatorStorageBackend` | No-op in this version (use write-time FIFO eviction above instead) |

The watermark path uses the same master-notification ordering as write-time eviction: selected keys are reported through the eviction handler before files are deleted. If master notification fails, `BucketStorageBackend` restores the prepared metadata and `StorageBackendAdaptor` restores the selected file records to the FIFO queue.

For `BucketStorageBackend`, write-time eviction and watermark eviction both use `PrepareEviction()` and `FinalizeEviction()`, so candidate selection is serialized by the same metadata lock. For `StorageBackendAdaptor`, write-time reactive eviction and watermark eviction use the same FIFO queue and space-accounting locks.

### Two-phase eviction protocol (BucketStorageBackend)

Eviction is split into two phases so the master is notified before files are deleted and no in-flight reads are interrupted.

**Phase 1 — `PrepareEviction()`** (under the exclusive metadata lock)

1. Reserve the incoming write's keys and logical bytes. When a physical cap is enabled, also reserve the block-rounded sizes of its data and metadata files. Watermark eviction uses a logical target without reserving a write.
2. Select whole buckets on the target disk. The logical quota includes pending writes and space awaiting eviction decisions from other rounds. The physical projection adds pending reservations to the disk scan, avoids counting bytes already visible in the scan twice, and subtracts the space the selected buckets would free.
3. Move matching keys into the pending read index and record each bucket's boundary in `PendingEviction`. If the selection cannot bring a write within both limits, restore the buckets, release the reservation, and return `NO_AVAILABLE_DISK`.

**Between phases** — notify master:

`FileStorage` sends the matched tenant-scoped keys and exclusive bucket ends in one `BatchEvictLocalDiskBuckets` RPC per selection. The master holds the target keys while checking eligibility and removing replicas. A promotion or prefetch pin protects its SSD source even when another copy is readable. A live read lease, a hard pin, or a `PROTECT` policy protects the last readable copy. An active soft pin does the same when soft-pin eviction is disabled. One protected or busy key defers its entire bucket without blocking independent buckets. Pending keys remain readable and visible to local file and size probes until the decision arrives.

The backend restores deferred buckets, rotates protected or busy buckets (`OBJECT_HAS_LEASE` or `UNAVAILABLE_IN_CURRENT_STATUS`) to the tail of `lru_index` and `fifo_index`, and skips them when selecting replacements in the same pass. It releases the write reservation before retrying and never resubmits approved buckets. A write can try another disk. Watermark eviction stays on the disk that triggered it.

With HA operation logging enabled, the master reserves one journal entry per distinct matching key and commits each bucket as a single group. Keep `MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT` (default 500) at or below `--oplog_batch_max_entries` (default 1024). Lowering the bucket limit only affects new files. If a legacy bucket exceeds the journal limit, the master leaves all its replicas intact.

Writes and watermark eviction skip each rejected oversized bucket for 30 seconds across calls without changing its LRU timestamp or FIFO sequence number. Each pass allows up to 64 selection rounds, so successive calls during the cooldown can get past more than 64 oversized buckets at the head. After the cooldown, eviction retries those buckets in their original LRU or FIFO order. If calls are more than 30 seconds apart, eviction can probe the same early buckets again before reaching later ones.

To reclaim legacy buckets, look for warnings like `[Evict] Skipping oversized bucket: bucket_id=42 disk_index=0 keys_sent=2000` in the store logs. The store logs each rejection without sampling. The 30-second cooldown limits repeats for each bucket. `keys_sent` counts the keys sent for that bucket and is an upper bound on the number the master matches. The sampled `HaJournal::Reserve` warning can miss the largest bucket.

Use the largest `keys_sent` value across all skipped buckets. Verify that the HA backend can store the entire encoded batch in one transaction, then raise `--oplog_batch_max_entries` to at least that value on all eligible masters and restart them using the normal HA rollout procedure. Retry eviction after the cooldown expires and confirm all skipped buckets were reclaimed before restoring the previous limit. If the matching key count drops enough on its own, a later pass can reclaim a bucket under the original limit. Never delete the files by hand or evict a subset of the keys to work around the limit.

Journal backpressure also leaves LRU timestamps and FIFO sequence numbers unchanged. If an earlier bucket with keys was approved in the same RPC, its reservation may have filled the journal. Later throttled buckets remain eligible for the next round. Otherwise, the backend skips throttled buckets for the rest of the pass.

A round counts toward the two-round backpressure limit if at least one bucket is throttled and every other bucket is throttled or oversized. A round of only oversized buckets leaves the count unchanged. Any other outcome resets it. At the limit, the backend stops retrying. Watermark eviction continues on the next disk.

If the cluster already uses `BatchEvictLocalDiskBuckets`, **upgrade all stores before the master**. The upgraded master returns `KEYS_EXCEED_BUCKET_LIMIT` for oversized buckets. Older stores treat this as a fatal error and abort the offload cycle or stop watermark eviction before checking the remaining disks.

**Upgrade the master first only when upgrading from a release without `BatchEvictLocalDiskBuckets`**. An older master cannot approve the new RPC, so upgraded stores restore pending buckets and can run out of write space. Older stores continue to use the per-key RPC without lease protection.

**Phase 2 — `FinalizeEviction(pending)`** (called after master notification):

For each evicted bucket:
1. Attempt to delete the `.meta` file first, reducing the chance that a later restart recovers a bucket whose master replica has already been removed.
2. Spin-wait (with a 10-second timeout) until `inflight_reads_ == 0`.
3. Evict any stale file-handle cache entries.
4. Delete the `.bucket` file.

This ordering ensures that (when file operations succeed) the master does not serve a stale disk-replica location for a deleted file, ongoing reads finish before removal, and freed space is available before `WriteBucket`. Cleanup failures after the master update are logged and treated as best-effort; a crash or filesystem failure that leaves both files intact still relies on cross-node reconciliation.

---

## io_uring File I/O

When `MOONCAKE_OFFLOAD_USE_URING=true` (on a build with `USE_URING`), supported storage backends use `UringFile` instead of POSIX `pread`/`pwrite`. The design eliminates inter-thread lock contention, which was the dominant latency source in the previous global-ring approach.

### Thread-local rings (`SharedUringRing`)

Each thread owns one `io_uring` ring in `thread_local` storage, initialized lazily on first use and destroyed when the thread exits:

- **No mutex between threads**: Each ring is accessed only by its owning thread, so concurrent I/O across threads runs in parallel with zero lock contention.
- **Within-thread batching**: Multiple SQEs can be enqueued before calling `io_uring_submit_and_wait`, exposing NVMe queue depth > 1 within a single thread (`batch_read` submits up to `QUEUE_DEPTH` = 32 independent reads per submission; `read`/`write`, `read_aligned`/`write_aligned`, `vector_read`/`vector_write`, and `datasync` delegate through the same ring).
- **No fixed-file registration**: Per-I/O `fdget()` overhead (~50 ns) is negligible compared to global-ring lock contention, so `IOSQE_FIXED_FILE` is not used.
- **No runtime POSIX fallback**: If a thread's `io_uring` I/O ring fails to initialize (for example, on an unsupported kernel or restricted seccomp environment), `UringFile` operations on that thread return `ErrorCode::INTERNAL_ERROR`. To switch back to `PosixFile`, explicitly set `MOONCAKE_OFFLOAD_USE_URING=false` (so it does not fall back to the legacy `MOONCAKE_USE_URING` alias) and restart the client.

### Fixed-buffer registration

The `ClientBuffer` staging area can be registered with `io_uring` as a **fixed buffer** so reads targeting that region use `io_uring_prep_read_fixed` instead of `io_uring_prep_read`, avoiding per-I/O page pinning overhead:

- **Register once, clone lazily per thread**: `UringFile::register_global_buffer()` applies `MADV_NOHUGEPAGE` (preventing `FOLL_LONGTERM` pinning failures under Transparent Huge Pages), chunks the region into slices of at most 1 GiB, and registers it **once** on a dedicated source ring via `io_uring_register_buffers`. Each I/O thread lazily clones the buffer table on first use via `io_uring_clone_buffers` (requiring liburing 2.9+ and Linux 6.13+).
- **Fallback to unfixed `io_uring` I/O**: If source registration or `io_uring_clone_buffers` is unsupported or fails, `UringFile` still performs normal unfixed `io_uring` I/O as long as the thread's I/O ring initialized successfully.
- **Synchronous unregistration**: Unregistering the global buffer increments a generation counter and coordinates through `RingRegistry` to synchronously revoke cloned buffer tables before the memory is released.

### O_DIRECT and alignment

`UringFile` supports an optional per-file `O_DIRECT` mode. When `use_direct_io_` is enabled on a file handle:

- The file descriptor is opened with `O_DIRECT`, and buffers, lengths, and offsets must be aligned to 4 KiB (`ALIGNMENT_ = 4096`).
- `read_aligned` and `write_aligned` validate alignment and return `ErrorCode::FILE_INVALID_BUFFER` on mismatch.
- For unaligned writes (such as serialized metadata), `write` allocates a temporary aligned bounce buffer via `posix_memalign`, copies the data, writes it, and frees the buffer.

### Integration with storage backends

- **BucketStorageBackend**: When `use_uring_` is enabled (and `USE_URING` is compiled in), uses `UringFile` with `O_DIRECT` for **reads** (`.bucket` and `.meta`) and for `packed` `.bucket` writes (`MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=packed`). `.meta` writes and default/`aligned` `.bucket` writes use `PosixFile` (`aligned` enables `O_DIRECT` via `fcntl` when supported). A file-handle cache (`file_cache_`) avoids repeated `open`/`close` for hot buckets, and entries are evicted before deletion.
- **OffsetAllocatorStorageBackend**: When built with `USE_URING` and `MOONCAKE_OFFLOAD_USE_URING=true`, opens `kv_cache.data` with `O_DIRECT` and `UringFile`; otherwise uses buffered `PosixFile`. Global fixed-buffer registration is driven by `FileStorage` via `UringFile::register_global_buffer()`.
- **StorageBackendAdaptor (FilePerKey)**: When `use_uring_` is enabled, uses `UringFile` for **both** reads (with `O_DIRECT`) and writes (buffered, without `O_DIRECT`).

---

## Metadata Recovery on Restart

On startup, `FileStorage::Init()` calls `StorageBackend::ScanMeta()`, which reads recoverable on-disk metadata and invokes a callback (`MasterClient::NotifyOffloadSuccess`) to re-register existing objects with the master without application intervention. Recovery behavior depends on the backend:

| Backend | Restart recovery behavior |
|---------|---------------------------|
| `BucketStorageBackend` | Recovers `.meta` files located directly in each configured `storage_path` and removes orphaned `.bucket` files directly in `storage_path` that have no matching metadata. Subdirectories are neither descended nor cleaned (configure a client's own directory as `storage_path` to recover its buckets). Scanned buckets are pinned against eviction while re-registration batches are in flight. |
| `StorageBackendAdaptor` (FilePerKey) | Scans existing object files and re-registers their keys with the master, rebuilding the in-memory FIFO queue. |
| `OffsetAllocatorStorageBackend` | Controlled by `MOONCAKE_OFFSET_PERSIST_MODE` (default `disabled`):<br>• **`disabled`**: truncates `kv_cache.data` and clears metadata on startup; previously offloaded objects are not recoverable.<br>• **`relaxed`** (periodic write-triggered checkpoint after `MOONCAKE_OFFSET_PERSIST_INTERVAL_SECONDS` plus best-effort shutdown checkpoint) and **`strict`** (durable checkpoint after each completed `BatchOffload`; interrupted batches are not atomic): `Init()` calls `TryRecoverFromMetadata()`. `kRecovered` preserves data and index and re-registers keys via `ScanMeta`; `kTransientError` fails `Init()` to protect persisted data instead of wiping it; only `kNoMeta` or `kCorrupt` (or resizing `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES`) falls back to truncating and starting fresh. Keep `MOONCAKE_OFFSET_RECORD_CRC=true` (default) for torn-write verification; when combined with FIFO eviction, neither `relaxed` nor `strict` guarantees a point-in-time snapshot across a crash before the next checkpoint. |
| `NvmeKvStorageBackend` | `ScanMeta()` is a no-op; previously written objects are not re-registered across restarts. |
| `DistributedStorageBackend` | `oss`/`s3` run under `LOCAL_DISK` offload (see [Object Storage Offload](../../deployment/object-storage-offload.md)); `posix`/`hf3fs`/`kvcs-lowlevel` run in `DFS` mode and skip `FileStorage::Init()`'s `LOCAL_DISK` recovery path. |
