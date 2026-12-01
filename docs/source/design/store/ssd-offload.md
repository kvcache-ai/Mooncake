# SSD Offload Design

## Overview

Mooncake Store supports offloading KV cache objects from distributed memory to local SSD. This extends the effective cache capacity beyond DRAM limits at lower cost, while preserving the performance characteristics of the hot path through zero-copy RDMA-based memory transfers.

SSD offload is implemented as a background subsystem within the **real client** process. It is transparent to the application: a `Put` that would otherwise be evicted from memory is persisted to disk, and a `Get` that finds no memory replica automatically falls back to reading from SSD.

For multi-turn conversation benchmark results, see [Mooncake SSD Offload Benchmark](../../performance/mooncake/ssd-offload-benchmark-results.md).

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                  Application (vLLM, etc.)               │
└──────────────────────────┬──────────────────────────────┘
                           │ MooncakeDistributedStore API
                           ▼
┌─────────────────────────────────────────────────────────┐
│                      Real Client                        │
│                                                         │
│  ┌──────────────────────────────────────────────────┐   │
│  │                  FileStorage                     │   │
│  │  ┌────────────┐  ┌──────────────────────────┐    │   │
│  │  │  Heartbeat │  │   ClientBuffer (staging) │    │   │
│  │  │   Thread   │  └──────────────────────────┘    │   │
│  │  └─────┬──────┘                                  │   │
│  │        │ offload / load                          │   │
│  │        ▼                                         │   │
│  │  ┌─────────────────────────────────────────┐     │   │
│  │  │        StorageBackendInterface          │     │   │
│  │  │  ┌───────────┐ ┌──────────┐ ┌────────┐  │     │   │
│  │  │  │  Bucket   │ │FilePerKey│ │Offset  │  │     │   │
│  │  │  │  Backend  │ │ Backend  │ │Alloc.  │  │     │   │
│  │  │  └───────────┘ └──────────┘ └────────┘  │     │   │
│  │  └─────────────────────────────────────────┘     │   │
│  └──────────────────────────────────────────────────┘   │
│                                                         │
│  ┌──────────────────────────────────────────────────┐   │
│  │         In-memory distributed KV cache           │   │
│  │              (Transfer Engine / RDMA)            │   │
│  └──────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────┘
                           │
                    Local SSD / NVMe
```

The key components are:

- **FileStorage**: The top-level coordinator. It owns the storage backend, a staging buffer (`ClientBuffer`), and background threads for heartbeating and buffer garbage collection.
- **StorageBackendInterface**: An abstract interface implemented by three backends (see below). Responsible for the actual on-disk layout and I/O.
- **Heartbeat thread**: Periodically contacts the master. The master returns a list of objects to offload; the heartbeat thread writes them to SSD and notifies the master of completion.
- **ClientBuffer**: A pre-registered, O_DIRECT-aligned staging area used for zero-copy reads from SSD back into application memory.

---

## Data Flow

### Offload (memory → SSD)

The offload path is driven entirely by the heartbeat thread inside `FileStorage`. No write path from the application is involved.

```
Heartbeat Thread          Master                  Local Memory Segment
      │                     │                             │
      │─OffloadObjectHB ───▶│                             │
      │◀─ {key→size} map ───│  (objects to evict from     │
      │                     │   memory to SSD)            │
      │                     │                             │
      │─ BatchQuery(keys) ───────────────────────────────▶│
      │◀─ {key→Slice} ────────────────────────────────────│
      │                     │                             │
      │  [PrepareEviction: remove old buckets, notify master via BatchEvictDiskReplica]
      │─ BatchEvictDiskReplica(evicted_keys) ────────────▶│ (master removes stale replicas)
      │  [FinalizeEviction: delete evicted files]
      │                     │                             │
      │  BatchOffload(slices) → StorageBackend → SSD      │
      │                     │                             │
      │─ NotifyOffloadSuccess(keys, metadata) ───────────▶│
      │                     │  (master adds LOCAL_DISK    │
      │                     │   replica to object entry)  │
```

Step by step:

1. **Heartbeat**: The heartbeat thread wakes up every `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` seconds and calls `client_->OffloadObjectHeartbeat(enable_offloading_, offloading_objects)`. The master replies with a map of `{key → size}` for objects it has selected to evict from memory.
2. **Read slices from memory**: `FileStorage::OffloadObjects` groups the keys into buckets (for `BucketStorageBackend`) and calls `BatchQuerySegmentSlices` to obtain `{key → Slice}` from the local memory segment via `client_->BatchQuery`.
3. **Eviction** (if capacity limit is set): Before writing, `PrepareEviction` removes old buckets from metadata under the exclusive lock and collects their keys. The `eviction_handler` callback calls `client_->BatchEvictDiskReplica` to notify the master in one batched RPC. `FinalizeEviction` then deletes the corresponding files.
4. **Write to SSD**: `StorageBackend::BatchOffload` serializes and writes the key-value data to disk.
5. **Notify master**: On success, the `complete_handler` calls `client_->NotifyOffloadSuccess(keys, metadatas)`. The master adds a `LOCAL_DISK` replica entry (carrying the real client's RPC address as `transport_endpoint`) to the object's replica list.

### Load (SSD → memory)

The default load path involves three parties: the **requesting client**, the **target client** that holds the SSD data, and the **Transfer Engine** for data movement.

```
Requesting Client                 Target Client                    Master
       │                                    │                         │
       │─ BatchGet(keys) ──────────────────────────────────────────▶│
       │◀─ QueryResult {replicas: [LOCAL_DISK(rpc_addr)]} ──────────│
       │                                    │                         │
       │  (no memory replica available)     │                         │
       │─ batch_get_offload_object(keys, sizes) ───────────────────▶│
       │                                    │                         │
       │                    FileStorage::BatchGet                     │
       │                    → StorageBackend::BatchLoad               │
       │                    → read from SSD into ClientBuffer         │
       │                                    │                         │
       │◀─ BatchGetOffloadObjectResponse ───│                         │
       │   {batch_id, pointers[], transfer_engine_addr, gc_ttl_ms}   │
       │                                    │                         │
       │─ Transfer Engine: BatchGetOffloadObject ──────────────────▶│
       │  (RDMA/TCP: pull data from ClientBuffer into app memory)     │
       │◀─ done ────────────────────────────│                         │
       │                                    │                         │
       │─ release_offload_buffer(batch_id) ────────────────────────▶│
       │                                    │ (free ClientBuffer slot)│
```

For a same-process GPU destination, FileStorage reads into a quota-bounded pinned restore arena and submits H2D copies to the caller's GPU slices. Tensor ranges use a source offset, avoiding another CPU staging allocation. This path requires local memcpy and a pinned quota; CPU and remote restores are unchanged.

Step by step:

1. **Query master**: The requesting client calls `client_->BatchGet(keys, ...)` to query the master for replica locations. If the object has been offloaded, the master returns a `LOCAL_DISK` replica descriptor containing the target client's RPC address (`transport_endpoint`).
2. **Select the owner path**: For a different process, the requesting client calls `batch_get_offload_object(keys, sizes)` on the target client identified by `transport_endpoint`. For a same-process GPU restore with pinned quota and local memcpy enabled, it calls the local `FileStorage::BatchGetLocal` path.
3. **Response with buffer pointers**: Remote requests receive pointers within `ClientBuffer`, plus a `batch_id`, Transfer Engine address, and buffer lease TTL. The local path receives pointers within the pinned restore arena and keeps their allocation owner in the requesting process.
4. **Transfer data**: Remote restores use the Transfer Engine (RDMA or TCP). The same-process pinned branch submits H2D copies from the local restore arena and supports per-object source offsets for tensor payloads.
5. **Release buffer**: Remote restores call `release_offload_buffer(batch_id)` and retain TTL GC as a failure fallback. A same-process allocation is held by an RAII owner through the synchronous H2D operation and released automatically on success or failure; it is never published in the remote batch map.

---

## Bounded local streaming restore

`MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ=true` enables a CPU restore path for
objects owned by the same Store client. The bucket backend pins each source
file while a bounded set of staging slots reads and copies chunks into the
caller's destinations, bypassing loopback offload RPCs and TransferEngine
copies. Whole objects and ranges can exceed the staging arena. The default is
disabled.

`MOONCAKE_OFFLOAD_READ_IO_THREADS` configures the per-client offload RPC
worker pool size (default 8, valid range 1–128), initialized lazily on first
offload read/verify RPC (`batch_get_offload_object`,
`batch_get_offload_object_ranges`, `verify_disk_replica`). It replaces the
detached, process-wide `coro_io` global block pool with a work-stealing,
per-client `asio::thread_pool` that is drained and joined before
`FileStorage::Shutdown()`, keeping teardown lifecycle isolated and avoiding
thread explosion in multi-client processes.

Streaming read tuning knobs (validated when
`MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ=true` on `BucketStorageBackend`):

- `MOONCAKE_OFFLOAD_STREAM_SLOT_BYTES`: per-slot staging size (default `1 MiB`,
  valid range `1 B–64 MiB`).
- `MOONCAKE_OFFLOAD_STREAM_SLOTS`: reusable slot count (default `4`, valid
  range `1–64`; `slots * normalized_slot_bytes` must fit in the staging arena).
- `MOONCAKE_OFFLOAD_STREAM_READ_THREADS`: lazily created `pread` worker threads
  (default `4`, valid range `1–64`, must be `<= max_outstanding`). Local CPU
  restores copy chunks inline on the calling thread without spawning a separate
  write thread pool.
- `MOONCAKE_OFFLOAD_STREAM_WRITE_THREADS`: lazily created async write workers
  for owner-push streaming writes (default `2`, valid range `1–64`).
- `MOONCAKE_OFFLOAD_STREAM_MAX_OUTSTANDING`: upper bound on accepted read tasks
  and unique open bucket leases (default `64`, valid range `slots–65536`; keys
  in the same bucket share one open file descriptor and `BucketReadGuard`, and
  eviction skips read-pinned buckets). Full executors apply backpressure.
- Plan limits: each batch is bounded to at most `65536` chunks and `65536`
  destination fragments. Shutdown waits for accepted local reads before
  releasing their staging memory.

Destination pointers, staging-arena aliasing, non-empty slice limits, and
destination overlaps are checked before opening any bucket files. Deduplicated
bucket sources are then opened and read-pinned within `max_outstanding` before
range planning enforces the remaining `65536` chunk and fragment budgets prior
to writing any destination bytes. Overlapping destinations and preflight
capacity/budget limits (`NOT_SUPPORTED` / `NO_AVAILABLE_HANDLE`) fall back to
the existing sequential restore path; invalid ranges, arena-aliasing
destinations, exhausted staging arenas (`BUFFER_OVERFLOW`), shut-down
`FileStorage` (`UNAVAILABLE_IN_CURRENT_STATUS`) or draining `RealClient`
(`INTERNAL_ERROR`), and post-preflight I/O errors (`FILE_READ_FAIL`) fail
directly. An I/O failure after copying starts reports failure after accepted
work has drained. Publish the destination data only after the read succeeds.

### Optional streaming io_uring

Set `MOONCAKE_OFFLOAD_STREAM_USE_URING=true` together with local streaming
to use persistent ordinary-READ `io_uring` workers (lazily created on first
streaming read; idle workers block in `poll()` without periodic wakeups). Each
worker owns one ring and retains every source and staging slot until its CQE is
consumed. Partial reads continue from the completed offset, and transient
`-EINTR`/`-EAGAIN` completions have a finite retry budget. Submission
backpressure keeps accepted work within the configured limit.

If `io_uring` is unavailable at build or runtime, or if a previous batch left
the persistent `io_uring` read executor in a failed state, a warning is logged
and subsequent local streaming batches fall back to the portable `pread` driver
(queued or unsubmitted operations on a failed worker complete with
`FILE_READ_FAIL`, and a broken ring tears down cleanly so shutdown never hangs).
Both drivers drain accepted work before releasing source leases or staging
slots.

## Owner-push streaming reads (development)

`MOONCAKE_OFFLOAD_SSD_PUSH=true` enables the owner-push streaming read engine
for RFC #5768. In this path, a requester registers destination regions in
`DestinationRegistry` and sends a `kReadInto` request with inline resolved
views; the owner runs `SsdDirectReadOwner` backed by
`FileStorage::ReadOwnerStreaming` (with `PrepareSsdTcpWriteTarget` over
acknowledged TCP v2) and returns a drained `SsdReadResultV1`.

The owner-read controller provides request validation, bounded admission,
terminal-result caching, and destination-registration lifetime tracking.
Integration supplies the trusted peer bindings, a control-call adapter, an SSD
reader, and a transport write target. The adapter must authenticate both
directions before interpreting a reply as evidence of drain.

`SsdFixedL2Requester::ReadWithRecovery` makes bounded recovery attempts (and
stops promptly if the requester closes). A result without a terminal snapshot
retains the registered allocation owner and records the attempt as pending; if
a concurrent `Recover` drains the attempt, `ReadWithRecovery` surfaces the
observed terminal snapshot. Only managed allocations may use this API. A raw
borrowed application pointer requires an independent receiver fence before the
application can reuse it after a failed call.

Retired owner request IDs are stored as per-session bounded, coalesced ranges.
Recovering one ID retires that ID alone, allowing earlier requests to arrive
out of order. The terminal cache evicts by completion time. Running attempts
retain their resource credits, while an admitted operation abandoned before
start returns its credits with a rejected result.

This component is exercised through injected transport and storage adapters.
The network listener, authenticated bootstrap, epoch retirement, and the
public managed-buffer API are integration work tracked by RFC #5768.
## Storage Backends

### BucketStorageBackend (default)

Objects are grouped into **buckets** before being written to disk. Each bucket produces two files:

- **`.bucket`** — binary data file containing serialized key-value records
- **`.meta`** — metadata file describing the keys and byte offsets within the data file

Bucket IDs are monotonically increasing timestamps with a sequence suffix, so `buckets_` (a `std::map<int64_t, BucketMetadata>`) is always ordered by creation time.

**Grouping strategy** (`GroupOffloadingKeysByBucket`): objects are accumulated into a bucket until either `bucket_size_limit` (default 256 MB) or `bucket_keys_limit` (default 500) is reached. Objects that do not fill a complete bucket are held in `ungrouped_offloading_objects_` and retried on the next heartbeat.

Set `MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS=1` before starting a client to write its final partial bucket in the same offload cycle. The default is `0`, preserving the existing grouping policy. The setting is read when the bucket backend configuration is created; an existing backend does not change when the environment changes.

This opt-in policy avoids the deferred-task loss described in [issue #3006](https://github.com/kvcache-ai/Mooncake/issues/3006): carrying only keys and sizes across heartbeats does not preserve their offload tasks. Flushing the tail keeps eligible objects in the cycle that owns those tasks. It does not change completion notification, write-failure handling, or the on-disk format. Smaller buckets can increase file/metadata overhead and reduce write efficiency; this policy does not guarantee a disk replica if an offload fails. An alternative is to retain the tasks across cycles while waiting for full buckets, as proposed in [PR #3009](https://github.com/kvcache-ai/Mooncake/pull/3009).

Set `MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=aligned` to write bucket data files with `O_DIRECT` instead of through the page cache. Each object then takes whole 4 KiB blocks: zeros and the key, ending on a block boundary, then the value padded with zeros to a block boundary. The metadata offset still points at the key, so readers find the value at `offset + key_size` as before, and the logical sizes in the metadata exclude the padding. When every slice of a value starts on a 4 KiB boundary and every slice but the last is a 4 KiB multiple, its whole blocks are written from the caller's buffers; the key blocks, the last partial block of each value and values with other slices are copied into an aligned per-thread buffer first. The writes go out with `pwritev`, at most `IOV_MAX` iovecs each, and `fdatasync` and the `.meta` write follow as before. If the file system rejects `O_DIRECT`, or its direct I/O alignment exceeds 4 KiB, the same aligned writes go through the page cache. A bucket being written reserves its padded size, which the `max_total_size`, free-space and `max_physical_bytes` checks see; once it is written, the total size and the space an evicted bucket is expected to free count only keys and values, and so does `bucket_size_limit`. Offloaded data does not stay in the page cache, so reads of freshly offloaded objects go to the device.

**In-flight read tracking**: A `BucketReadGuard` RAII object increments `BucketMetadata::inflight_reads_` on construction and decrements it on destruction. This allows safe deletion of bucket files even when concurrent reads are in progress.

**Ownership contract (`storage_path`)**: LOCAL_DISK allows **one live client per `storage_path`**. `BucketStorageBackend::Init()` opens `.mooncake_local_disk.lock` under that directory and takes a non-blocking exclusive `flock`; a second live client fails Init immediately with an actionable error (`storage_path already held by another live client … use standalone store or per-client directories`). Do not delete the lock file while a client is running — that would release the flock for other processes. `flock` is only meaningful on local filesystems (NFS and similar may not honor exclusive locks the same way).

Recovery and orphan cleanup inspect only files directly in `storage_path`. Subdirectories may belong to other clients and are neither adopted nor cleaned by the parent backend. To recover a client's buckets, configure its own directory as `storage_path`; a parent directory does not aggregate nested buckets. The optional physical disk cap still measures the whole subtree's usage.

**Bucket-id pid salt (defense in depth)**: `BucketIdGenerator` mixes `getpid() & SEQUENCE_MASK` (`SEQUENCE_BITS = 12`, so pids alias mod 4096) into the starting id so two clients that somehow race in the same second are less likely to emit the same sequence. The salt only **narrows** the restart/collision window; it is not a substitute for exclusive ownership. The load-bearing guards remain the path `flock` and `O_EXCL` when creating a new bucket data file.

### StorageBackendAdaptor (FilePerKey)

Each object is stored as an individual file. The file path is derived from the key via a two-level hash-sharded directory structure to avoid large flat directories. This backend is simple and easy to inspect but does not scale well to millions of objects.

### OffsetAllocatorStorageBackend

A single pre-allocated file (`kv_cache.data`) is shared by all objects. Space within the file is managed by an `OffsetAllocator`. Metadata is sharded across 1024 independent maps to reduce lock contention under high concurrency. Records follow the layout `[key_len: u32 | value_len: u32 | seq: u64 | flags: u32 | crc32: u32 | key | zero padding | value]`. The value region always starts at a 4 KiB boundary within the record (padding is a pure function of `key_len`) so that DMA writers (e.g. GDS/cuFile) can use aligned file offsets. `seq` is a monotonic stamp used by restart recovery to drop post-checkpoint writes; `crc32` is a CRC-32C over header prefix + key + value and is present only when `flags & kFlagHasCrc` (see `enable_record_crc` in `OffsetAllocatorBackendConfig`).

---

## Eviction

### Write-time eviction (BucketStorageBackend)

When `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE` is set, the backend evicts existing buckets to make room before writing a new one. Eviction is disabled by default (`BucketEvictionPolicy::NONE`).

### Physical disk cap (BucketStorageBackend)

`MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE` bounds `total_size_`, a *logical* byte counter kept in memory: incremented on write, decremented per object as buckets are evicted. Two properties limit what it can guarantee:

- It is **per backend instance**. At runtime each instance's `total_size_` counts only the bytes *it* wrote. Because LOCAL_DISK enforces one live client per `storage_path`, deploy **per-rank / per-client directories** (or separate disks) rather than pointing several ranks at the same `ssd_offload_path` — a second live client now fails at Init. On restart, `Init()` rebuilds `total_size_` by scanning that exclusive `storage_path_`.
- It is **logical, not physical**. It ignores filesystem block rounding and can lag the real on-disk footprint — a 256 MB bucket file stays on disk until every object packed into it has been evicted.

`MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES` (default `0` = disabled) adds a hard cap on the *real* on-disk usage of the offload directory, measured by `ActualDiskBytesUsedLocked()`:

- It scans `storage_path_` with `std::filesystem::recursive_directory_iterator` and sums `stat.st_blocks * 512` over the entries. `st_blocks` is the number of 512-byte blocks actually allocated to a file — a fixed POSIX unit, independent of the filesystem block size — so the total equals what `du` reports and what a Kubernetes `emptyDir` `sizeLimit` is accounted against (it includes block rounding and excludes sparse holes).
- The scan is scoped to `storage_path_`. With the one-client-per-path contract, each rank should use its **own** directory (or disk); the physical cap then bounds that rank's footprint only. A shared offload directory across live clients is no longer a supported deployment shape — Init fails fast instead. (A cap on the global sum across ranks would require master-side aggregation and is out of scope here.)
- The scan is cached for `MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS` (default 500 ms; `<= 0` re-scans on every check) to bound its cost, and is snapshotted once per `PrepareEviction` call under the metadata lock. `FinalizeEviction` invalidates the cache after deleting files so the next check re-measures.
- If the directory cannot be scanned — an open error, or an iteration error partway through — the function **fails closed**: it reports the cap as reached and does not cache the partial total, so a transient scan failure drives eviction/rejection instead of silently disabling the cap.

The two caps are independent and may be combined; when both are set a write must satisfy both, and eviction continues until the projected post-eviction usage is under both limits.

### Proactive watermark eviction

`FileStorage::Heartbeat()` also calls the backend-level proactive disk watermark path when `MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION=true`. The high watermark decides when eviction starts and the low watermark decides the target usage after eviction. This path is independent of write admission, so disk usage can move back toward the low watermark even when no new write arrives.

| Backend | Candidate source |
|---------|------------------|
| `BucketStorageBackend` | The configured bucket eviction policy (`FIFO` or `LRU`) |
| `StorageBackendAdaptor` | The FIFO file queue rebuilt by `StorageBackend::Init()`; `ScanMeta()` restores object keys for recovered files |
| `OffsetAllocatorStorageBackend` | No-op in this version |

The watermark path uses the same master-notification ordering as bucket write-time eviction: selected keys are reported through the eviction handler before files are deleted. If master notification fails, `BucketStorageBackend` restores the prepared metadata and `StorageBackendAdaptor` restores the selected file records to the FIFO queue.

For `BucketStorageBackend`, write-time eviction and watermark eviction both use `PrepareEviction()` and `FinalizeEviction()`, so bucket candidate selection is serialized by the same metadata lock. For `StorageBackendAdaptor`, write-time reactive eviction and watermark eviction use the same FIFO queue and space-accounting locks.

### Policies

| Policy | Candidate selection |
|--------|---------------------|
| `FIFO` | `buckets_.begin()` — always the oldest bucket, since `buckets_` is ordered by bucket ID |
| `LRU` | `lru_index_`, ordered by `{last_access_ns_, bucket_id}` — the bucket with the smallest last-read timestamp |

`last_access_ns_` is an atomic `int64_t` updated on every `BatchLoad` with relaxed ordering. Buckets that have never been read have `last_access_ns_ == 0` and are therefore always evicted first under LRU, giving FIFO-among-unread semantics.

### Two-phase eviction protocol

Eviction is split into two phases to ensure that the master is notified before files are deleted, and that no in-flight reads are interrupted.

**Phase 1 — `PrepareEviction(required_size)`** (called under exclusive lock):

1. Repeatedly call `SelectEvictionCandidate()` until the projected post-eviction usage is within every configured cap: `total_size_ + required_size <= max_total_size` (logical), and — when `max_physical_bytes > 0` — `physical_used_start + required_size - accumulated_freed_space <= max_physical_bytes` (physical), where `physical_used_start` is the `ActualDiskBytesUsedLocked()` snapshot taken once at the start of the call. If the candidate supply is exhausted before the caps are satisfied, the write is rejected with `FILE_WRITE_FAIL`.
2. For each selected bucket: remove it from `buckets_` and `object_bucket_map_`, subtract its size from `total_size_`.
3. Collect all evicted keys and bucket metadata into a `PendingEviction` struct and return it — no file I/O at this point.

**Between phases** — notify master:

The caller invokes the `eviction_handler` callback with the full list of evicted keys. The handler calls `MasterClient::BatchEvictDiskReplica`, which sends one batched RPC to the master and receives a per-key result.

**Phase 2 — `FinalizeEviction(pending)`** (called after master notification):

For each evicted bucket:
1. Attempt to delete the `.meta` file first, reducing the chance that a later
   restart recovers a bucket whose master replica has already been removed.
2. Spin-wait (with a 10-second timeout) until `inflight_reads_ == 0`.
3. Evict any stale file-handle cache entries.
4. Delete the `.bucket` file.

This ordering provides the following behavior when the relevant file operations
succeed:
- The master never serves a stale disk-replica location for a file that has already been deleted.
- Ongoing reads complete successfully before their files are removed.
- Freed disk space is available for the incoming write before `WriteBucket` is called.

Cleanup failures after the master update are logged and treated as best-effort.
A crash or filesystem failure that leaves both files intact still requires
cross-node reconciliation; local file ordering alone cannot make that window
transactional.

---

## io_uring File I/O

When `MOONCAKE_OFFLOAD_USE_URING=true`, the storage backends replace POSIX `pread`/`pwrite` calls with an io_uring-based implementation (`UringFile`). The design prioritizes eliminating inter-thread lock contention, which was the dominant latency source in the previous global-ring approach.

### Thread-local rings (`SharedUringRing`)

Each thread owns exactly one `io_uring` ring, stored in `thread_local` storage. This means:

- **No mutex between threads.** Each ring is accessed only by its owning thread, so concurrent I/O from multiple threads is fully parallel with zero synchronization overhead.
- **Within-thread batching.** Multiple SQEs can be enqueued before calling `io_uring_submit_and_wait`, exposing NVMe queue depth > 1 within a single thread. `batch_read` exploits this to issue up to `QUEUE_DEPTH` (32) independent reads in one submission.
- **File-descriptor registration is omitted.** The per-I/O `fdget()` overhead (~50 ns) is negligible compared to the lock contention (> 1 ms) the old global ring imposed, so `IOSQE_FIXED_FILE` is not used.

Rings are initialized lazily on first use and destroyed when the thread exits. If ring initialization fails (e.g., kernel too old), the backend falls back gracefully to POSIX I/O.

### Fixed-buffer registration

The `ClientBuffer` (the staging buffer used for SSD reads) is registered with io_uring as a **fixed buffer** via `io_uring_register_buffers`. When a read destination falls within the registered region, the backend uses `io_uring_prep_read_fixed` instead of `io_uring_prep_read`, which avoids a per-I/O `mmap`/`munmap` in the kernel and reduces system-call overhead.

Buffer registration is global but applied **lazily per thread**: `g_buf` stores the base address and length atomically; each thread-local ring calls `ensure_buf_registered()` on its first I/O and registers the buffer independently. This avoids a global barrier at startup.

To prevent `io_uring`'s `FOLL_LONGTERM` page pinning from failing on systems with Transparent Huge Pages (THP) enabled, `MADV_NOHUGEPAGE` is applied to the buffer region before registration. This forces the kernel to back the range with 4 KB pages, making long-term pinning reliable regardless of system THP policy.

### O_DIRECT and alignment

`UringFile` supports an optional `O_DIRECT` mode. When enabled:

- All file descriptors are opened with `O_DIRECT`.
- Buffers, lengths, and offsets must be aligned to 4 KB (`ALIGNMENT_ = 4096`).
- For unaligned writes (e.g., metadata serialized into a `std::string`), the backend allocates a temporary aligned bounce buffer via `posix_memalign`, copies the data, performs the aligned write, and frees the bounce buffer.
- `read_aligned` and `write_aligned` are the primary I/O paths; they assert alignment constraints and delegate directly to the ring.

### I/O operations

| Method | Description |
|--------|-------------|
| `read` / `write` | Contiguous read or write, chunked into up to `QUEUE_DEPTH` SQEs per submission |
| `read_aligned` / `write_aligned` | Same as above but with alignment preconditions for O_DIRECT |
| `batch_read` | Submits multiple independent reads (different offsets) in batches of up to `QUEUE_DEPTH`, maximizing NVMe queue utilization |
| `vector_read` / `vector_write` | Scatter/gather I/O: one SQE per `iovec`, submitted in batches |
| `datasync` | Issues `IORING_FSYNC_DATASYNC` and waits for completion |

### Integration with storage backends

- **BucketStorageBackend**: uses `UringFile` for both bucket data files and metadata files when `use_uring_` is set. A file-handle cache (`file_cache_`) avoids repeated `open`/`close` for hot buckets. On eviction, the cache entry is explicitly removed before the file is deleted to prevent stale handles.
- **OffsetAllocatorStorageBackend**: opens the single pre-allocated data file with `O_DIRECT` and `UringFile`, and uses `GetFileInstance()` to expose the file handle for external buffer registration.
- **StorageBackendAdaptor** (FilePerKey): uses `UringFile` for reads when `use_uring_` is set; writes use POSIX paths.

## Metadata Recovery on Restart

On startup, `FileStorage::Init` calls `StorageBackend::ScanMeta`, which reads on-disk metadata and invokes a callback for each discovered object. The callback calls `MasterClient::NotifyOffloadSuccess` to re-register the objects with the master. This restores the full disk-replica view without any application-level intervention for the backends that preserve restart metadata, namely `BucketStorageBackend` and the file-per-key backend.

`OffsetAllocatorStorageBackend` is the exception. It truncates its pre-allocated data file during initialization and clears its in-memory metadata, so previously offloaded objects are not recoverable after a real client restart.
