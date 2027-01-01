# SSD Offload

## Overview

Mooncake Store supports offloading KV cache objects from distributed memory to a local filesystem path, typically backed by local SSDs. With `--enable_offload=true`, for objects with a DRAM replica on an offload-enabled client, the master eagerly queues asynchronous disk persistence at `PutEnd` by default, or defers persistence until memory eviction when `--offload_on_evict=true`. On a memory cache miss, the client automatically falls back to reading from the local filesystem-backed offload path.

For measured TTFT and throughput impact in multi-turn workloads, see [Mooncake SSD Offload Benchmark](../../performance/mooncake/ssd-offload-benchmark-results.md).

SSD offload requires the **Real Client** and supports two deployment modes:

- **Mode A: Embedded Real Client** — the Python process embeds the Real Client, and SSD offload runs inside the Python process.
- **Mode B: Standalone Real Client + DummyClient** — a standalone `mooncake_client` process runs SSD offload, and the Python process connects via a DummyClient.

In both modes, all SSD reads and writes happen within the Real Client (embedded or standalone).

SSD offload does not use the master's `--root_fs_dir` option. Configure the local disk path on each Real Client with `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH`; the master tracks offloaded objects as `LOCAL_DISK` replicas. `--root_fs_dir` is a legacy parameter from an older persistence path and may cause issues when used with `--enable_offload=true`.

## Startup Steps

### Step 1: Create the SSD storage directory

```bash
mkdir -p /nvme/mooncake_offload
```

### Step 2: Start the master

```bash
mooncake_master \
    --rpc_port=50051 \
    --enable_offload=true
```

### Step 3A (Mode A): Start the application with embedded Real Client

Pass `enable_ssd_offload=True` and `ssd_offload_path` to `MooncakeDistributedStore.setup(...)` (replace `<machine-ip>` and `<rdma-device>` with your node's reachable IP and RDMA device, e.g. `mlx5_0`), and optionally set environment variables to configure the storage backend:

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
store.setup(
    local_hostname="<machine-ip>",
    metadata_server="P2PHANDSHAKE",
    global_segment_size=4 * 1024 * 1024 * 1024,  # 4 GB
    local_buffer_size=512 * 1024 * 1024,  # 512 MB
    protocol="rdma",
    rdma_devices="<rdma-device>",
    master_server_addr="127.0.0.1:50051",
    enable_ssd_offload=True,
    ssd_offload_path="/nvme/mooncake_offload"
)
```

### Step 3B (Mode B): Start the standalone real client with SSD offload enabled and connect it with the dummy client

Set the SSD offload environment variables and start `mooncake_client` with `--enable_offload=true` (replace `<machine-ip>` and `<rdma-device>` with your node's reachable IP and RDMA device, e.g. `mlx5_0`):

```bash
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/nvme/mooncake_offload
export MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=bucket_storage_backend

mooncake_client \
    --master_server_address="127.0.0.1:50051" \
    --host="<machine-ip>" \
    --protocol="rdma" \
    --device_names="<rdma-device>" \
    --port=50052 \
    --global_segment_size="4 GB" \
    --enable_offload=true \
    --metadata_server="P2PHANDSHAKE"
```

The application (e.g., SGLang) connects to the standalone real client on the **same host** (and in the same network namespace, since non-zero `local_buffer_size` exchanges shared-memory file descriptors over the local abstract Unix socket) via the `MooncakeDistributedStore` Python SDK (replace `<machine-ip>` with the host address of your local `mooncake_client`). The Python process acts as a DummyClient; SSD offload and fallback loading are handled by the standalone real client process.

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
store.setup_dummy(
    mem_pool_size=4 * 1024 * 1024 * 1024,  # 4 GB
    local_buffer_size=512 * 1024 * 1024,  # 512 MB
    server_address="<machine-ip>:50052"   # mooncake_client RPC address from Step 3B
)
```

> **Note:** When using `bucket_storage_backend` or `file_per_key_storage_backend`, the real client scans existing SSD metadata on startup and reports it to the master automatically. `offset_allocator_storage_backend` truncates its data file on startup by default (`MOONCAKE_OFFSET_PERSIST_MODE=disabled`), and recovers persisted metadata across restarts when `MOONCAKE_OFFSET_PERSIST_MODE` is set to `relaxed` or `strict`.

---

## Real Client Parameters

| Flag | Default | Description |
|------|---------|-------------|
| `--metadata_server` | `http://127.0.0.1:8080/metadata` | Metadata server connection string |
| `--master_server_address` | `127.0.0.1:50051` | Master address |
| `--host` | `0.0.0.0` | This machine's externally reachable IP. Accepts `ip:port` to specify the data plane port for TransferEngine |
| `--port` | `50052` | Real client RPC listening port |
| `--device_names` | ` ` | NIC name(s), e.g. `eth0` or `mlx5_0` |
| `--protocol` | `tcp` | Transport protocol: `tcp` or `rdma` |
| `--global_segment_size` | `4 GB` | Memory pool size allocated for this node |
| `--enable_offload` | `false` | **Must be set to `true` to enable SSD offload** |
| `--start_offload_rpc_server` | `true` | Start the dedicated offload TCP RPC server on an OS-assigned ephemeral port (`batch_get_offload_object`, `batch_get_offload_object_ranges`, `release_offload_buffer`, `verify_disk_replica`, `prefetch_offload_object`). Effective only when `--enable_offload=true`; peers must be able to reach this port over TCP (leave `MC_RPC_PROTOCOL` unset or `tcp` on clients issuing SSD restore RPCs, even when `--protocol=rdma` is used for data transfers, because neither offload listener enables RDMA RPC). Keep this enabled for deployments serving DummyClient SSD reads: setting `false` routes disk reads, buffer release, stale-replica verification (`verify_disk_replica`), and delegated prefetch onto the fixed `--port` main client RPC listener, where the default `--threads=1` can stall or deadlock on both local loopback and concurrent cross-node DummyClient SSD reads |
| `--enable_ssd_prefetch` | `false` | Enable best-effort SSD-to-DRAM prefetch on exist probes (callers must also pass `ExistOptions.prefetch_to_memory=true`, default `false`), demand-side get kicks (only `get_buffer`/`get`/`get_tensor` and `batch_get_into_multi_buffers`, not `batch_get_buffer`/`get_batch`, `get_into`, or `batch_get_into`), and remote delegations. For remote SSD replicas, both the requesting Real Client and the SSD holder must enable prefetch (see [SSD Prefetch](../../design/store/ssd-prefetch.md)) |
| `--ssd_prefetch_cooldown_sec` | `5` | Memory-pressure backoff window in seconds for SSD prefetch (`0` disables). Demand-side get kicks bypass the requester's cooldown, though a remote holder still honors its own cooldown |
| `--ssd_prefetch_dedup_ttl_sec` | `30` | Per-key prefetch trigger deduplication TTL in seconds (`0` disables) |
| `--threads` | `1` | Number of RPC server threads |

---

## Master Offload Parameters

These flags control when the master asks clients to persist objects to SSD, whether SSD-only objects can be promoted back to DRAM, and how much offload work can be queued during eviction.

| Flag | Default | Description |
|------|---------|-------------|
| `--enable_offload` | `false` | Enables the master-side SSD offload control plane. Set this on the master and on every real client that owns SSD storage |
| `--offload_on_evict` | `false` | Defer SSD persistence until memory eviction selects an object. When `false`, successful `Put` completion queues eager SSD persistence |
| `--offload_force_evict` | `false` | If offload-on-evict exceeds the per-cycle offload cap, force-evict excess objects instead of leaving them in DRAM |
| `--offloading_queue_limit` | `50000` | Maximum pending offload objects per local disk segment. Must be greater than `0` and at most `100000000` |
| `--offload_cap_ratio` | `0.5` | Per-eviction-cycle cap as a fraction of `offloading_queue_limit`; range `[0.0, 1.0]`. Default cap is `25000` objects per cycle |
| `--offload_on_evict_async` | `false` | Asynchronous offload-on-evict, see {ref}`below <ssd-offload-async-offload-on-evict>`. Needs `--offload_on_evict=true` and no OpLog |
| `--offload_on_evict_stall_ms` | `30000` | Async offload-on-evict: a store that has reported none of its copies in flight for this long is stalled. Must be greater than `0` |
| `--offload_on_evict_backoff_ms` | `200` | Async offload-on-evict: how long a cycle that queued and freed nothing holds back the next one |
| `--offload_ordered_buckets` | `false` | Hand each client its offload tasks in the order they were queued instead of hash order, so that objects queued together share a bucket. Takes effect with `--enable_offload=true` — see {ref}`Ordered bucket packing <ssd-offload-ordered-buckets>` |
| `--promotion_on_hit` | `false` | Promote SSD-resident objects back to DRAM after read hits |
| `--promotion_admission_threshold` | `2` | Minimum CountMinSketch count before promotion is admitted. Set `1` to disable second-touch gating |
| `--promotion_max_per_heartbeat` | `1` | Maximum promotion tasks returned to one client per heartbeat. Keep conservative for large objects because each task does SSD read plus memory write |
| `--promotion_queue_limit` | `50000` | Maximum in-flight promotion tasks tracked by the master |

Start with `--enable_offload=true` for eager SSD persistence. Add `--offload_on_evict=true` when SSD writes should happen only under memory pressure. For SSD-heavy workloads where offload-on-evict is dropping too many objects, raise both `--offloading_queue_limit` and `--offload_cap_ratio`; for example, `--offloading_queue_limit=500000 --offload_cap_ratio=0.8` allows up to `400000` objects to be queued in one eviction cycle.

> **Warning:** Do not combine `--offload_on_evict=true` with OpLog (`--enable_oplog=true`) if you rely on automatic `LOCAL_DISK` offload. `--offload_on_evict=true` disables `PutEnd` enqueueing, while OpLog takes precedence in memory eviction (`OpLogReclaimer` instead of `OffloadingReclaimer`), so neither normal offload enqueue path runs.

(ssd-offload-async-offload-on-evict)=

### Asynchronous offload-on-evict (`--offload_on_evict_async`)

Plain `--offload_on_evict=true` cannot keep up with a high put rate: an object queued for offload frees nothing until its copy lands, so every eviction cycle walks past its target and queues every expired object it meets; the trigger fires again every 10 ms while the copies are in flight; nothing bounds the copies in flight; and the memory of a landed copy waits for a later cycle to come back to the object. Puts then wait on allocation failures.

`--offload_on_evict_async=true` (default `false`) changes how eviction drives the offloads:

| | `--offload_on_evict=true` | with `--offload_on_evict_async=true` |
|---|---|---|
| Cycle target | Queued objects do not count; the cycle queues every candidate | A queued object counts toward the target (`--eviction_ratio` of the objects, more when usage overshoots the watermark) |
| Trigger | Memory usage over `--eviction_high_watermark_ratio`, or an allocation failure | Usage **minus the memory whose copy is in flight to a store that is not stalled** over the watermark, or an allocation failure. An allocation failure while at least `--eviction_ratio` of DRAM is in flight to stores that reported a copy (or got their first) within `max(5 x --offload_on_evict_backoff_ms, 1 s)` (at most `--offload_on_evict_stall_ms`) waits for those copies (a cycle then frees only objects already on disk); a store quiet for longer is not waited on |
| Copies in flight | Unbounded (the mailbox limit only bounds what a store has not picked up yet) | At most `--offloading_queue_limit` x `--offload_cap_ratio` objects per store, queued or taken; a full store holds back only its own objects. A store that has copies in flight and has reported none of them (landed or failed) for `--offload_on_evict_stall_ms` is stalled: it gets no more copies, and its copies in flight count as used memory, until it reports one |
| Memory freed | By a later cycle | When the copy lands (`NotifyOffloadSuccess`), unless the object was read, pinned or taken by another task meanwhile, in which case eviction judges it again later |
| `--offload_force_evict` | Drops past the per-cycle cap, also on watermark cycles | Drops an object it cannot queue only after a failed allocation (or with usage past halfway from the watermark to full) |
| A cycle that achieved nothing | Retried every 10 ms | The next one waits `--offload_on_evict_backoff_ms`, or until a copy ends. A put over the watermark wakes the eviction thread only when it is idle, not for every put while copies are in flight |
| Victim order | Oldest lease first | Oldest lease first, also under sustained overload: an object kept because its store is full keeps its place for the next room, and a cycle ends once every store is full |

Requirements and fallback: the master needs `--enable_offload=true` and `--offload_on_evict=true` and must not run with the OpLog (`--enable_oplog`), which uses its own reclaimer. If any is missing, the master logs one warning at startup and keeps the configured mode. HA with leader election and no OpLog is supported (see the failover caveat below). With the requirements met, `--offloading_queue_limit` x `--offload_cap_ratio` must be at least `1` and `--offload_on_evict_stall_ms` above `0`; otherwise the master logs an error at startup and keeps offload-on-evict synchronous. Memory eviction with offload-on-evict, async or not, walks the eviction index on one thread: `--eviction_worker_threads` does not apply to it. The three master settings can also be set in the master's configuration file (`offload_on_evict_async`, `offload_on_evict_stall_ms`, `offload_on_evict_backoff_ms`).

| Setting | Where | Default | Description |
|---|---|---|---|
| `--offload_on_evict_async` | master | `false` | The behaviour above. The master hands each copy to its store with a token (`OffloadTaskItem::token`, a struct_pack compatible field, so older stores and masters still interoperate) and registers a landed copy only if its task still carries that token: the report of a copy whose object was removed or replaced, or whose task failed or expired, never creates or overwrites the key |
| `--offload_on_evict_backoff_ms` | master | `200` | How long a cycle that queued and freed nothing holds back the next one, unless a copy ends sooner |
| `--offload_on_evict_stall_ms` | master | `30000` | A store that has copies in flight and has reported none (nor received its first) for this long is stalled: a hung store, or a heartbeat reply that never reached it. Keep it at least three times the stores' `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` plus one bucket write (see the caveats) |
| `--offloading_queue_limit` x `--offload_cap_ratio` | master | `50000` x `0.5` | Copies one store may have in flight. Each must cover what the store receives between two heartbeats, or eviction backs off (`master_offload_evict_no_room_total`) |
| `--eviction_ratio` | master | `0.05` | Share of the evictable objects one cycle queues, plus the overshoot past the watermark. Also the amount in flight that makes an allocation failure wait for landings |
| `--eviction_high_watermark_ratio` | master | `0.90` | The headroom above it (1 - ratio of DRAM) has to absorb the puts of one evict-to-land interval: the store's heartbeat pickup plus its bucket write |
| `--offload_force_evict` | master | `false` | See the table above. Not recommended with this mode (see the caveats) |
| `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` | real clients | `10` | How often a store picks up its copies. Eviction hands work out in bursts, so a short interval (e.g. `1`) keeps the copies in flight, and the memory they pin, small |

How the master keeps track: each store's offload queue on the master (`LocalSsdTaskDispatcher`) keeps every copy eviction queued to the store, with its token, from the moment it is queued until the store reports it (landed or failed), it expires, or the store's disk goes. That is where a store's room, its last report and the bytes it has in flight are read from; the eviction thread's pacing (the backoff, and waking up when a copy ends) is the eviction coordinator's. When an object goes while a store is copying it, its memory is detached from the object and held by that copy until it ends, so a later put does not reuse it. A managed weight member's move to cold storage is tracked the same way, but takes no eviction room.

Example:

```bash
# master
mooncake_master \
    --rpc_port=50051 \
    --enable_offload=true \
    --offload_on_evict=true \
    --offload_on_evict_async=true \
    --offloading_queue_limit=20000 \
    --offload_cap_ratio=0.5 \
    --eviction_ratio=0.03 \
    --eviction_high_watermark_ratio=0.9

# every real client
export MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=1
mooncake_client --enable_offload=true ...
```

Master metrics (only reported with the mode on):

- `master_offload_evict_pending_bytes`, `master_offload_evict_pending_objects`: memory queued for offload whose copy has not ended.
- `master_offload_evict_stalled_bytes`: of those, the bytes queued to stalled stores.
- `master_offload_evict_freed_total`, `master_offload_evict_freed_bytes_total`: memory freed as copies landed. These frees are not counted in `master_evicted_key_count` / `master_evicted_size_bytes`, which count what the eviction cycles themselves released.
- `master_offload_evict_kept_total{reason=read_again|pinned|busy}`: landed copies whose memory stayed.
- `master_offload_evict_write_latency_ms`, `master_offload_evict_free_latency_ms`: from eviction queueing the copy to the copy being registered, and to its memory being freed as it landed. A copy whose memory stayed is not in the second.
- `master_offload_evict_lease_wait_total`: landed copies whose memory stayed because a reader took a lease while the copy was written (`kept_total{reason=read_again}`); a later eviction frees it without another copy.
- `master_offload_evict_no_room_total`: pushes refused because the store had its full share in flight (or has stalled), or its queue was full.
- `master_offload_evict_stale_landings_total`: copy reports whose token no task carries any more; never registered.
- `master_offload_evict_round_skipped_total{reason=no_room|wait_for_landings}`: eviction ticks over the watermark that did not run a full cycle (`wait_for_landings`: a cycle that queues nothing new and frees only objects already on disk). Ticks held back by the backoff are not counted: the eviction thread sleeps through them.
- `master_offload_evict_waited_for_frees_total`: the `wait_for_landings` ticks alone.
- `master_offload_evict_detached_total`: sources detached from their object, which was removed while a store was copying them, and held until that copy ended.

Caveats:

- An object is written to SSD only when it leaves DRAM, so after a master restart without the OpLog the DRAM-only hot set is gone; write-through keeps it readable from SSD.
- HA failover (leader election, no OpLog): the new leader does not know the copies the old one had in flight or their tokens. A store's later report of such a copy carries a token no task holds, so it is dropped as stale (`master_offload_evict_stale_landings_total`) and not registered: the new leader cannot tell whether the source stayed pinned while the store read it. The copy stays on the store's disk, unregistered, like any copy the master declines (the last caveat says when a later copy of the key replaces it), and a store that re-registers its disk content after a restart or a re-mount registers it as before (its rescan reports without tokens). The orphaned copies are at most what each store had in flight at the failover: `--offloading_queue_limit` x `--offload_cap_ratio` objects per store.
- A remove of an object whose copy a store already took (`Remove`, forced or not, `RemoveAll`, `RemoveByRegex`, `BatchRemove`, `BatchReplicaClear`) succeeds at once, and a copy still queued is cancelled. The source's memory of a taken copy stays allocated, and charged to that store, until the copy is reported, its store's disk is unmounted, or it would have expired; the report registers nothing (`master_offload_evict_detached_total`). An upsert of such a key still waits for the copy (`OBJECT_HAS_REPLICATION_TASK`), as before.
- Disk unmount: a store that drains its disk first waits for the offload pass it is running (and stops it at the next bucket), so no copy it took is still reading its source when the master ends the store's copies and frees their detached sources. A store from before this change drains without waiting; with such stores, keep `--offload_on_evict_async` off or upgrade the stores first.
- Stall window: a store counts as stalled after `--offload_on_evict_stall_ms` in which it reported none of its copies (landed or failed), and gets no new copies until it reports one; a copy that is cancelled or expires does not count. A store's heartbeat alone does not count: a heartbeat reply lost on the way holds copies that will never land, and counting heartbeats would keep them in the in-flight discount until they expire. A store that took copies and then stays quiet longer than the window (several lost heartbeat replies, or a heartbeat interval at least as long as the window) is held there until a copy is reported or expires (`--put_start_release_timeout_sec` after it was queued, 600 s by default; the eviction thread ends an expired copy within a second, round or not); with a single store, eviction then frees only what is already on disk. The default window (30 s) is three times the default heartbeat interval (10 s); keep that ratio if you change either.
- A store that hangs (or never receives its tasks) keeps getting copies until it counts as stalled, so it can pin up to its room (`--offloading_queue_limit` x `--offload_cap_ratio` objects) until the copies expire; a smaller stall window bounds how long the pool runs short meanwhile.
- Overload: while every store is full and usage stays over the watermark, eviction waits for a copy to end; after a failed allocation a cycle still walks the expired objects to find any already on disk, and one that frees nothing holds the next back for `--offload_on_evict_backoff_ms` or until a copy ends. The walks keep the eviction thread busy in proportion to the expired objects they meet.
- Without `--offload_force_evict`, a failed allocation waits for the landings once `--eviction_ratio` of DRAM is in flight, so under sustained put pressure puts go only as fast as the stores pick up and land the copies they are handed. A store that waits a full `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` after every tick, including one that wrote, lands about one batch per interval, and puts then go no faster than with plain offload-on-evict; a store that polls again right after a tick that wrote keeps up. Run the stores with such adaptive offload polling, and a short heartbeat interval.
- `--offload_force_evict` is not recommended with this mode. Under pressure a cycle stops counting queued copies toward its target and keeps queueing until every store is full, so SSD writes come in bursts, which raises read latency and the time from eviction to free; and, combined with a stall window too short for the heartbeat interval, a store judged stalled refuses copies that pressure cycles then drop.
- A failed copy (`NotifyOffloadSuccess` NACK) releases the object's slot at once, and eviction does not queue the object again for 10 seconds, except a cycle that may drop it. A copy that is never reported is released by the offload task timeout (`--put_start_release_timeout_sec`), queued or taken; unmounting a store's disk, or the store going away, ends the copies queued to it at once.
- A tenant's quota eviction subtracts what the tenant already has in flight to stores that are not stalled from its target, counts what it queues, and never drops.
- The `[EVICT] No memory freed` warnings of a cycle that only queued copies are expected: the memory is freed as the copies land.
- When the master declines to register a landed copy (stale token, removed object), the store keeps it on disk, unregistered. With `bucket_storage_backend` and reclaim on (the default), the next copy of that key to the same store drops it and writes the new value, and reclaim frees it once the object is removed (see {ref}`Reclaim of removed objects <ssd-offload-reclaim>`). With reclaim off (`MOONCAKE_OFFLOAD_RECLAIM_INTERVAL_SECONDS=0`), while the store re-registers its objects with the master, or with another backend, a later copy of that key is instead skipped by the store as a duplicate and reported as failed, so the key stays in DRAM (and is retried) until the store's disk eviction removes the old copy. This is the same as for any registration the master refuses.

---

## SSD Offload Configuration

### Core settings

| Environment Variable | Default | Description |
|---|---|---|
| `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` | `/data/file_storage` | Absolute path to the SSD storage directory. `bucket_storage_backend` also accepts a comma-separated list of paths to spread offload across several disks — see {ref}`Multiple disks <ssd-offload-multiple-disks>` |
| `MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR` | `bucket_storage_backend` | Storage backend type: `bucket_storage_backend`, `file_per_key_storage_backend`, `offset_allocator_storage_backend`, `nvme_kv_storage_backend` (see [NVMe KV Local-Disk Backend](./nvme-kv.md)), or `distributed_storage_backend` (see [Object Storage Offload](../object-storage-offload.md)) |
| `MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES` | `1342177280` (1.25 GB) | Client-side staging buffer size |
| `MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE` | unset (off) | Set `1` to allocate the staging buffer from HugeTLB pages. Requires `MC_STORE_USE_HUGEPAGE`; the page size is `MC_STORE_HUGEPAGE_SIZE`. Accepts `1`/`true`/`yes`/`on` (or `0`/`false`/`no`/`off`). See below |
| `MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES` | `0` | Size of the additional preallocated pinned-host arena for same-process SSD-to-GPU restores and DFS ranged-session reads into device memory. See the constraints below |
| `MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT` | `20000` | Max keys processed per iteration when scanning existing SSD metadata on startup |
| `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES` | `2199023255552` (2 TB) | Maximum disk usage |
| `MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT` | `10000000` | Maximum number of objects on disk |
| `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` | `10` | Regular interval for offload maintenance and idle heartbeat polling (seconds) |
| `MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS` | `100` | Fast offload-only re-poll interval after productive work. Must be greater than `0`; invalid values use the default |
| `MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS` | `1` | Interval in seconds for reclaiming expired offload buffers |
| `MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS` | `5000` | Lease time for buffers returned by `batch_get_offload_object` before GC reclaims them |
| `MOONCAKE_OFFLOAD_USE_URING` | `false` | Enable io_uring for async file I/O. If the process cannot create an io_uring (for example, a container seccomp profile blocks `io_uring_setup`), FileStorage logs an error and uses POSIX file I/O |
| `MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION` | `true` | Enable proactive local-disk eviction from the FileStorage heartbeat |
| `MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO` | `0.90` | Trigger proactive disk eviction when backend usage exceeds this ratio of its quota |
| `MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO` | `0.80` | Target backend usage ratio for proactive disk eviction |
| `MOONCAKE_OFFLOAD_READ_IO_THREADS` | `clamp(hardware_concurrency, 8, 32)` | Per-client worker thread count (`1–128`) for serving offload read RPCs (`batch_get_offload_object`, `batch_get_offload_object_ranges`). Initialized lazily and drained/joined during client teardown (`verify_disk_replica` uses a separate 2-thread pool so slow Master RPCs cannot starve SSD reads) |

A heartbeat that stored offload work re-polls immediately, then uses the busy interval for one regular heartbeat interval after the last productive tick. A heartbeat that only deferred new work is not productive: during a busy burst the next busy poll flushes the carried tail, while an idle client keeps the regular interval. Successful managed-weight `OffloadStream` writes count as stored work. A failed heartbeat ends the busy window and returns to the regular maintenance deadline. Idle clients return to the regular interval. Promotion and disk-watermark maintenance run only on regular ticks, and shutdown or disk-fence notifications still wake the heartbeat immediately.

The io_uring capability probe runs when each `FileStorage` is constructed; a
failed probe is not cached across instances. Falling back to POSIX also allows
pinned SSD restore to initialize when its arena is configured and local memcpy
is available. Direct callers of `CreateStorageBackend()` must select a supported
I/O mode themselves; the automatic fallback is provided by `FileStorage`.

The `MOONCAKE_OFFLOAD_*` watermark names are preferred. Short aliases `MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO` and `MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO` are also accepted. The high watermark must be greater than the low watermark.

The pinned restore quota is separate from `MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES`; it does not convert the normal FileStorage arena to pinned memory. It is allocated only when `MC_STORE_MEMCPY=1`. The arena is selected when the current process owns the SSD replica and the restore destination is GPU memory, and is also used as request-scoped staging for DFS ranged-session reads into device memory. Tensor payload ranges are copied from their source offset without an additional FileStorage staging allocation. Remote and CPU-destination reads continue to use the existing path. If the pinned quota is exhausted, the request uses the normal client buffer arena; if the quota cannot be pinned at startup, the optimization remains disabled. io_uring disables the pinned restore arena. The file-per-key backend may still use its own temporary pageable buffer internally; the bucket and offset-allocator backends can read into the supplied restore buffer directly.

The staging buffer is registered with the NIC so that remote readers can fetch SSD-loaded objects from it. By default it is backed by base pages, and some NICs (e.g. Pensando ionic) budget memory-registration translations per 4 KiB page: a multi-GiB staging buffer then fails to register or uses up the host-wide budget. Set `MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE=1` together with `MC_STORE_USE_HUGEPAGE=1` to allocate the staging buffer from HugeTLB pages of `MC_STORE_HUGEPAGE_SIZE`; with `MC_STORE_HUGEPAGE_SIZE=1GB`, an 8 GiB staging buffer needs 8 translations instead of about two million.

- Reserve these pages in addition to those that `MC_STORE_USE_HUGEPAGE` already takes for the global segment and the client (local) buffer.
- The mapping is rounded up to whole pages, so make `MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES` a multiple of the page size. The default (1.25 GiB) is a multiple of 2 MB pages but not of 512 MB or 1 GB pages: with 1 GB pages it maps 2 GiB. Startup logs a warning with the mapped, usable and wasted bytes when the size is not a multiple.
- With the mmap arena enabled (`MC_MMAP_ARENA_POOL_SIZE`), the staging buffer is taken from the arena's HugeTLB pool when it fits, and is then released only when the process exits; otherwise it is mapped directly.
- If the pages are not available, client setup fails with an error naming the page size and count; the staging buffer does not fall back to base pages.
- Without `MC_STORE_USE_HUGEPAGE`, or with a protocol that must allocate the staging buffer itself (`ubshmem`, `sunrise_link`, or `ascend` with FabricMem enabled), the switch is ignored with a warning. `MC_STORE_USE_HUGEPAGE` alone does not change the staging buffer.
- On Ascend (non-FabricMem, without HugeTLB), enabling `O_DIRECT` SSD offload (`MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=aligned` or `MOONCAKE_OFFLOAD_USE_URING=true`) automatically backs the Store host segment and SSD staging buffer with OS-pinnable private `mmap` + THP mappings instead of `aclrtMallocHost`, avoiding `EFAULT` on `O_DIRECT` reads/writes while preserving zero-copy writes.

### Read chunking

These settings apply on the reading client (the process that calls `batch_get_into`, `batch_get_into_multi_buffers` or `batch_get_buffer`), not on the owner. They are read when the client is created. Chunking is off by default.

| Environment Variable | Default | Description |
|---|---|---|
| `MOONCAKE_OFFLOAD_READ_CHUNK_BYTES` | `0` (off) | Maximum bytes per owner RPC when a batch read gets LOCAL_DISK objects from one owner. `0` sends all of an owner's objects in one RPC |
| `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY` | `4` | Chunks of one owner's read in flight at once, from `1` to `64`; a number outside that range is clamped with a warning. Used only when `MOONCAKE_OFFLOAD_READ_CHUNK_BYTES` is set, or with `MOONCAKE_OFFLOAD_READ_POOL`, where it is the number of chunks of one batch read in flight across all owners |
| `MOONCAKE_OFFLOAD_READ_POOL` | `0` (off) | `1` reads the chunks of every owner of one batch read through one pool instead of one owner after another; see Read pool below |
| `MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM` | `1` | With the pool, `batch_get_into_multi_buffers` starts the SSD reads on a thread of their own before it gets the batch's DRAM objects and waits for them afterwards. `0` reads them on the calling thread after the DRAM objects |
| `MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES` | `1` | With the pool, how many chunk reads of one batch read are repeated after `TRANSFER_FAIL`, from `0` to `3`; a larger number is clamped with a warning. `0` turns the retries off |

The owner stages each SSD read in its staging buffer (`MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES`) until the reader has pulled the data. If all of a batch's objects on one owner go in one RPC and add up to more than the free part of that buffer, the RPC fails with `BUFFER_OVERFLOW` for all of them. With chunking, each chunk is its own RPC, transfer and release, so one batch read holds at most about `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY` x `MOONCAKE_OFFLOAD_READ_CHUNK_BYTES` of an owner's buffer (an object larger than the cap is read as a chunk of its own). A batch whose objects on an owner fit in one chunk is still read with one RPC.

Turn chunking on when a batch's objects on one owner can add up to more than that owner's staging buffer. A starting point is `MOONCAKE_OFFLOAD_READ_CHUNK_BYTES=67108864` (64 MiB) with the default concurrency of `4`, which holds at most about 256 MiB of an owner's buffer per batch read. When several readers share an owner, keep the sum of their concurrency x chunk bytes well below the owner's buffer size.

With `MOONCAKE_OFFLOAD_USE_URING=true`, the owner pads each object's staging allocation for O_DIRECT reads: the object is rounded up to 4 KiB, plus 8 KiB. A chunk of many small objects therefore takes more of the staging buffer than its byte count, so leave room for the padding when you choose the chunk size.

The objects of a read are put into chunks in key order, so concurrent readers of the same batch send the same chunks. The owner reads a chunk that several readers request at the same time from SSD once for all of them, as it does for identical unchunked batches.

When a chunk fails with an error about the owner or the read as a whole (for example `RPC_FAIL`, `TRANSFER_FAIL`, `BUFFER_OVERFLOW`, `OBJECT_HAS_LEASE` or `LEASE_EXPIRED`), the owner's chunks that have not started are not sent, and the chunks in flight finish. A chunk that fails because the owner could not find or read its objects (`INVALID_KEY`, `OBJECT_NOT_FOUND`, `BUCKET_NOT_FOUND`, `FILE_NOT_FOUND`, `FILE_OPEN_FAIL` or `FILE_READ_FAIL`) fails only its own objects, and the read goes on. Objects from chunks that were read keep their data. A failed chunk's objects fail with its error, and the unsent objects fail with the error of the failed chunk with the lowest index among those that stopped the read. The master lease of each object is checked right after its chunk is read: an object whose lease has run out fails with `LEASE_EXPIRED`, and no further chunk is sent. Single-key reads (`get_buffer`, `get_into`, ranged reads) and Get Session range reads are not chunked.

#### Read pool

Without the pool, a batch read whose objects live on several owners reads the owners one after another, so it takes about as long as all the owners' reads added up. With `MOONCAKE_OFFLOAD_READ_POOL=1`, the reading client splits each owner's objects into the same chunks as above, interleaves the owners' chunks (one chunk of each owner in turn), and reads them with `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY` chunks in flight for the whole batch read: a chunk is sent as soon as one in flight finishes, so a slow chunk does not hold up the others. A batch read therefore holds at most about `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY` x `MOONCAKE_OFFLOAD_READ_CHUNK_BYTES` of the owners' staging buffers in total. While another owner still has chunks to send, one owner has at most `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY` - 1 chunks in flight (at least one), so an owner that hangs cannot take every slot. With `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY=1` there is only one slot, and an owner that hangs holds up the batch read. With `MOONCAKE_OFFLOAD_READ_CHUNK_BYTES=0`, each owner's objects are one RPC as without the pool, and up to `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY` owners are read at a time.

In `batch_get_into_multi_buffers`, the pooled SSD reads also run on a thread of their own while the batch's DRAM objects are transferred (`MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM`). That thread is started for each such call that has both DRAM and LOCAL_DISK objects, even with `MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY=1`; with `MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM=0` and a concurrency of `1`, every read stays on the calling thread.

Failures with the pool are per chunk:

- A chunk that fails with `TRANSFER_FAIL` is read once more, up to `MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES` repeated chunk reads per batch read. No other error is retried.
- `OBJECT_HAS_LEASE`, `BUFFER_OVERFLOW` and `RPC_TIMEOUT` mean the owner is overloaded, and `RPC_FAIL` that it could not be reached (the RPC client has already tried to connect by then, so another chunk would most likely wait as long to fail). That owner's chunks that have not started are not sent in this batch read: their objects fail with the same error, and the other owners are still read. Without the pool, these errors stop that owner's read as well. The same happens on the second chunk of the owner in a row that fails with an error about the owner or the read (any error but those that only concern the chunk's own objects, listed above); a chunk that is read resets that count.
- Any other error fails only the objects of its own chunk.
- The master lease of each object is checked right after its chunk is read, and also after a read that failed. Once a lease has run out, no further chunk of the batch read is sent to any owner and no chunk is retried: the object fails with `LEASE_EXPIRED` (or with its read's error, if the read failed), and so do the objects not sent.

In `batch_get_buffer`, an object that failed with any error but `LEASE_EXPIRED` still goes through the existing recovery of dangling replicas, as without the pool: the reader may ask the object's owner over the offload RPC whether its file is gone and read the object once more, also when the owner was cut off for this batch read as above.

With the pool off, batch reads behave as described in the previous paragraphs.

### Bucket backend settings

Applies when `MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=bucket_storage_backend`.

| Environment Variable | Default | Description |
|---|---|---|
| `MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES` | `268435456` (256 MB) | Max size per bucket |
| `MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT` | `500` | Max keys per bucket |
| `MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS` | `false` | Flush trailing partial buckets in the same offload cycle instead of retaining them across heartbeats |
| `MOONCAKE_OFFLOAD_WRITE_WORKERS` | `1` | Number of concurrent bucket offload workers (1–16). Values above 1 require local bucket storage with DFS disabled. For GPU-sourced buckets, estimate in-flight pinned host memory as one bucket payload per active worker (about 4 GiB when 16 workers each stage a full bucket at the default size). |
| `MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE` | `0` | Write mode: `0`/`false` keeps buffered writes; `packed` enables packed O_DIRECT/io_uring writes (`true`/`1` are aliases). Packed writes require a build with io_uring support and `MOONCAKE_OFFLOAD_USE_URING=true`; otherwise writes remain buffered. `aligned` enables aligned O_DIRECT writes, which do not need io_uring (see below). Unknown values fail backend initialization. `.meta` writes stay buffered with their exact protobuf length. |
| `MOONCAKE_OFFLOAD_BUCKET_COPY_THREADS` | `1` | Threads used only by `packed` direct writes, clamped to 1–8; invalid values use 1. Buckets smaller than 16 MiB always use one thread. |
| `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE` | `0` | Eviction threshold in bytes, applied **per disk** when `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST` is empty. When set to `0` and an eviction policy (`lru` or `fifo`) is active, each disk defaults to **90% of its physical disk capacity**; with `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=none`, no 90% default quota is synthesized. |
| `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST` | empty | Per-disk eviction thresholds as a comma-separated list, positionally aligned with the paths in `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH`; when set, it needs exactly one positive entry per path. Empty applies `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE` to every disk. See {ref}`Multiple disks <ssd-offload-multiple-disks>` |
| `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY` | `lru` | Eviction policy: `lru` (default) / `fifo` / `none` |
| `MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES` | `0` (disabled) | Best-effort eviction threshold on **real on-disk** bytes (`du`-equivalent) under each configured offload root (`0` disables). Leave headroom below hard volume limits such as Kubernetes `emptyDir.sizeLimit` — see [Eviction](#eviction) below. |
| `MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS` | `500` | How long the directory-scan result is cached before re-scanning, to bound the cost of the physical-usage check. `<= 0` scans on every check. |
| `MOONCAKE_OFFLOAD_RECLAIM_INTERVAL_SECONDS` | `10` | Interval between passes that reclaim buckets of objects the master removed; `0` disables reclaim. See {ref}`Reclaim of removed objects <ssd-offload-reclaim>` |
| `MOONCAKE_OFFLOAD_RECLAIM_CYCLE_SECONDS` | `120` | Target time for the passes to check every stored key against the master once. A lap takes longer when passes hit their time limit. |

LRU is the default both for environment-based configuration and for a directly
constructed `BucketBackendConfig`. Set the policy to `fifo` to retain creation-order
eviction, or `none` to disable policy-based eviction. LRU adds a relaxed atomic
access-timestamp update per bucket read by `BatchLoad`, plus eviction-index
maintenance. Access timestamps are not persisted: recovered buckets start at zero
and tie-break by bucket ID until reads update them, so ordering after a restart
initially resembles FIFO.

Eviction reclaims buckets without compacting or moving live payloads. However,
evicted data may be offloaded again, so the write volume under LRU depends on the
workload; a higher hit rate alone does not establish lower SSD wear. Compare the
increase in `mooncake_ssd_write_bytes_total` per completed request alongside hit
rate using the same replay and settings, changing only the eviction policy.
Per-drive host-write counters can reveal uneven writes and help assess each
SSD's endurance budget; this client counter does not measure physical NAND
writes or device-internal garbage collection.

To enable four workers with buffered writes, set these variables before
starting the offload owner.

```bash
export MOONCAKE_OFFLOAD_WRITE_WORKERS=4
export MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=0
```

Buffered and aligned writes support multiple workers with or without io_uring.
Packed writes also support multiple workers when io_uring is enabled.

Capacity checks include all in-flight write reservations on the selected disk,
even with one worker. With eviction disabled (`none`), node-wide limits and
per-disk quotas both apply. Capacity-blocked buckets may be retried once after
the in-flight writes finish.

For `packed` direct bucket writes, each writing thread retains a 4096-byte-aligned buffer
that grows to fit its largest bucket and is released when the thread exits.
Only the end of the data file is zero-padded to a 4096-byte boundary; key order,
metadata offsets, and logical lengths keep the existing format. Data writes and
`datasync` finish before metadata is written and the local index is committed.

To enable direct writes with parallel packing, set these variables before
starting the offload owner:

```bash
export MOONCAKE_OFFLOAD_USE_URING=true
export MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=packed
export MOONCAKE_OFFLOAD_BUCKET_COPY_THREADS=8
```

Unset `MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE` or set it to `0`/`false` and restart the
owner to return to buffered writes. Set `MOONCAKE_OFFLOAD_BUCKET_COPY_THREADS=1`
to retain direct writes with serial packing. Previously written buckets remain
readable with either configuration.

Parallel packing competes for CPU and memory bandwidth and creates up to seven
helper threads per bucket. All copies finish before I/O submission. If a helper
thread cannot be created, existing copies finish before the whole bucket is
copied serially. The retained buffer increases resident memory per writer.
Filesystems that do not support O_DIRECT have no automatic buffered fallback;
disable the direct-write option on those filesystems.

`aligned` writes bucket data files with `O_DIRECT` instead of through the page
cache, each value at a 4 KiB-aligned file offset. Values in 4 KiB-aligned
buffers are written from those buffers; other values are copied into a
per-thread buffer that can grow to the bucket size. Each object takes up to
about 8 KiB more disk space (measured: 3% with 128 KiB values; about 12% with
64 KiB + 100 B values by the layout), and the bucket size limit and the total
size of written buckets count only keys and values, so it suits large values.
Offloaded data is not left in the page cache. Where the filesystem refuses
`O_DIRECT`, the same aligned writes go through the page cache. Where the kernel
cannot pin the value buffers for `O_DIRECT` (for example USM, FabricMem,
`ubshmem`, or external segments), the first write fails with `EFAULT`; that
bucket is copied and written again, a warning is logged once, and from then on
every value is copied into the per-thread buffer before it is written. That
buffer then grows to one padded bucket per writer thread (about
`MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES`, 256 MB by default) and is kept until the thread exits, which adds to
the process's RSS. Buckets written this way remain readable with the option
off.

(ssd-offload-ordered-buckets)=

### Ordered bucket packing

A client packs the objects of one heartbeat into buckets in the order the
master hands them over. By default that is the hash order of the master's
offload queue, so a bucket holds an arbitrary subset of the objects queued for
the client between two heartbeats. Objects written together, such as the KV
blocks of one prefix, end up in several buckets. Reading them back then touches
several bucket files, and with `lru` eviction a read also refreshes the
unrelated objects that share those buckets.

Start the master with `--offload_ordered_buckets=true` (or
`offload_ordered_buckets: true` in its config file) to keep the order. The
clients need no setting:

- The master hands each client its offload tasks in the order they were
  queued: at `PutEnd`, or by eviction with `--offload_on_evict=true`. A task
  removed before the heartbeat is skipped; one queued again takes its new
  place.
- The client packs buckets in that order. With
  `MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS=0` (the default), the partial last
  bucket of one heartbeat opens the first bucket of the next, so objects
  queued on either side of a heartbeat still share a bucket.

Only which objects share a bucket follows the order; the layout of the objects
inside a bucket file is unchanged. The master logs a line at startup when the
flag is on. The on-disk format does not change, and buckets written either way
stay readable. A real client's in-process master (`enable_embedded_master`)
cannot turn ordered delivery on, so its clients keep hash order.

(ssd-offload-multiple-disks)=

### Multiple disks

`MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` accepts a comma-separated list of storage
roots, so one real client can offload across every SSD on the machine instead of
being capped by the capacity and bandwidth of a single drive. Empty entries,
such as `/nvme0/a,,/nvme1/a` or a trailing comma, are rejected at startup
rather than skipped, so the client never runs on fewer disks than the list has
entries:

```bash
export MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=bucket_storage_backend
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/nvme0/mooncake_offload,/nvme1/mooncake_offload
export MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru
# Optional: 200 GB on the first disk, 400 GB on the second
export MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST=$((200 * 1024 * 1024 * 1024)),$((400 * 1024 * 1024 * 1024))
```

- **Bucket backend only.** `file_per_key_storage_backend` and
  `offset_allocator_storage_backend` use the configured path as a single
  directory and do not understand a comma list. Configure exactly one path for
  those backends.
- **Each root is validated independently.** Every entry must be an absolute path
  to an existing, writable directory; whitespace around entries is trimmed, and
  empty entries are rejected at startup. Roots must not nest inside one another,
  or startup fails — separate disks are the point, and overlapping roots would
  double-count usage.
- **Exclusive storage ownership.** For filesystem-backed `LOCAL_DISK` backends,
  always give each live Real Client its own offload directory (and its own
  directory on every disk when multiple disks are configured) — do not point
  multiple TP ranks at the same path. `bucket_storage_backend` enforces this at
  runtime with an exclusive `flock` on every configured root, failing `Init()`
  with `storage_path already held by another live client` if any directory is
  already held; other filesystem-backed backends do not acquire this lock, so
  directory isolation must still be maintained by configuration. Independent
  `nvme_kv_storage_backend` clients must use separate NVMe KV namespaces rather
  than relying on separate directories. See the ownership contract in
  [SSD Offload design](../../design/store/ssd-offload.md).
- **Writes are spread round-robin** across the disks that can admit the incoming
  bucket, so all drives stay in use. Selection is not free-space-greedy: that
  collapses onto a single disk once the drives equalize.
- **Reads run in parallel across active disks.** When more than one root is
  configured, `BucketStorageBackend::Init()` creates a dedicated read I/O pool
  of `min(max(4, 2 * disk_count), 16)` persistent threads, separate from
  `MOONCAKE_OFFLOAD_WRITE_WORKERS`. Batches touching multiple disks group
  bucket reads by disk and open at most one bucket file per disk at a time.
  Single-root deployments allocate zero read-pool threads, and batches hitting
  only one disk run inline on the caller thread.
- **Adding disks to a node that already has data is a gradual rebalance, not an
  instant one.** Round-robin only steers *new* writes; it does not move
  existing buckets. The original disk keeps serving its existing buckets and
  keeps evicting under pressure while the new disks fill from empty, and under
  LRU a bucket that stays hot never migrates off the original disk. Usage
  evens out naturally as the original disk's older buckets age out and get
  replaced by round-robin writes, but this can take a while — treat the
  imbalance as expected during that window rather than a misconfiguration.
- **Quotas, eviction and the physical cap are per disk.** Each disk keeps its own
  usage counter, its own FIFO/LRU order and its own
  `MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES` accounting, so a busy disk evicts
  without disturbing the others.
- **Per-disk quotas** come from `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST`
  when set. Entries are matched to paths by position, so the list must have
  exactly one positive entry per path. Because a wrong guess would silently put
  a disk on its neighbour's quota, the backend refuses to start on an empty or
  unparsable entry (such as `100,,300` or a trailing comma) and on a list whose
  length differs from the number of paths, logging the reason. To give every
  disk the same quota, use `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE` instead.
  When neither is set and an eviction policy is enabled, each disk defaults to
  90% of *its own* physical capacity.
- **On restart**, each root is scanned and every bucket is re-bound to the disk
  its metadata file was found on. The disk assignment is not persisted, so
  existing offloaded data stays readable with no migration step — but reordering
  or removing entries in the path list changes nothing about where existing
  buckets live, while removing a disk from the list makes its buckets
  unreachable.

(ssd-offload-file-per-key-settings)=

### File-per-key backend settings

Applies when `MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=file_per_key_storage_backend`.

| Environment Variable | Default | Description |
|---|---|---|
| `MOONCAKE_OFFLOAD_FSDIR` | `file_per_key_dir` | Subdirectory name created under `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` |
| `MOONCAKE_OFFLOAD_ENABLE_EVICTION` | `true` | Enables local-storage eviction logic for this backend. Short alias: `ENABLE_EVICTION` |

---

## Storage Backends

### `bucket_storage_backend` (recommended)

Groups multiple objects into bucket files. Reduces filesystem overhead, supports efficient batch I/O, and supports FIFO and LRU eviction.

**File layout:**
```
/nvme/mooncake_offload/
├── 7004160000001.bucket   # data file (multiple KV pairs, integer bucket ID)
├── 7004160000001.meta     # metadata file
├── 7004160000002.bucket
└── ...
```

Best for: general-purpose use, large-scale deployments.

### `file_per_key_storage_backend`

Stores each object in an individual file. Simple and easy to inspect, but generates many small files at scale. See {ref}`File-per-key backend settings <ssd-offload-file-per-key-settings>` above for `MOONCAKE_OFFLOAD_FSDIR` and `MOONCAKE_OFFLOAD_ENABLE_EVICTION`.

Best for: debugging or small-scale deployments.

### `offset_allocator_storage_backend`

Pre-allocates a single large file and manages offset-based allocation within it. Highest concurrency via 1024-shard metadata.

- **Restart persistence:** Controlled by `MOONCAKE_OFFSET_PERSIST_MODE` (default `disabled`). In `disabled` mode, initialization truncates the data file and clears metadata, so previously offloaded objects are not recoverable after a restart. Set `relaxed` (checkpoints written during subsequent `BatchOffload` calls once `MOONCAKE_OFFSET_PERSIST_INTERVAL_SECONDS` has elapsed, plus a best-effort checkpoint on clean shutdown) or `strict` (durable checkpoint after each completed `BatchOffload`, though an interrupted batch is not atomic) to recover metadata and re-register objects on restart. Neither `relaxed` nor `strict` guarantees a point-in-time snapshot across a crash before the next checkpoint saves, because extents freed by FIFO eviction or key overwrites/upserts can be reused and overwritten by newer writes. Keep `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES` unchanged across restarts: resizing it causes capacity-mismatch fallback, which deletes the checkpoint and truncates the data file (rebuilding the cache from empty).
- **Capacity and write-time eviction:** `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES` sets the pre-allocated file size directly (100%, no safety margin), so set it below physical disk capacity. By default (`MOONCAKE_OFFSET_EVICTION_POLICY=none`), writes fail once capacity is full; set `MOONCAKE_OFFSET_EVICTION_POLICY=fifo` to enable write-time FIFO eviction.

| Environment Variable | Default | Description |
|---|---|---|
| `MOONCAKE_OFFSET_PERSIST_MODE` | `disabled` | Metadata persistence mode: `disabled`, `relaxed` (write-triggered checkpoint after interval + best-effort shutdown checkpoint), or `strict` (durable checkpoint after each completed `BatchOffload`; interrupted batches are not atomic) |
| `MOONCAKE_OFFSET_PERSIST_INTERVAL_SECONDS` | `60` | Minimum interval in seconds before a subsequent `BatchOffload` triggers a checkpoint in `relaxed` mode (must be `>= 5`; not a background timer, so idle writes before a crash may remain uncheckpointed) |
| `MOONCAKE_OFFSET_RECORD_CRC` | `true` | Attach CRC-32C checksums to newly written records (`0`/`false`/`off` disables for new writes; recovery checks each record's header flag, so existing checksummed records are still verified). Keep enabled for restart recovery unless storage guarantees prevent torn writes, because unchecksummed records skip payload verification and rely only on checkpoint sequence guards |
| `MOONCAKE_OFFSET_EVICTION_POLICY` | `none` | Write-time eviction policy: `none` or `fifo` |
| `MOONCAKE_OFFSET_HIGH_RATIO` | `0.90` | High usage ratio in `(0, 1]` that triggers write-time eviction (used for both byte and key watermarks) |
| `MOONCAKE_OFFSET_LOW_RATIO` | `0.80` | Low target usage ratio in `(0, high_ratio)` for write-time eviction (used for both byte and key watermarks) |
| `MOONCAKE_OFFSET_MAX_CAPACITY_NODES` | `0` (auto) | Override for allocator node capacity when initializing a fresh allocator (`0` auto-derives from pre-allocated file size; ignored on a successful `relaxed`/`strict` recovery, which restores the saved node limit) |
| `MOONCAKE_OFFSET_MAX_EVICT_PER_OFFLOAD` | `4096` | Maximum keys evicted in a single eviction pass (`> 0`); `BatchOffload` processes objects individually, so multiple objects in one batch can each trigger an eviction pass |

Best for: high-concurrency scenarios with many small objects.

### Other offload descriptors

- `nvme_kv_storage_backend`: writes directly to an NVMe KV device; see [NVMe KV Local-Disk Backend](./nvme-kv.md).
- `distributed_storage_backend`: selects an adapter from `MOONCAKE_DFS_FS_ADAPTER` (if set) or `MOONCAKE_DISTRIBUTED_FS_TYPE` (default `hf3fs`). Only `oss` and `s3` (when built with the corresponding adapter support) route `LOCAL_DISK` offload to object storage; `posix`, `hf3fs` (requires a `USE_3FS` build; otherwise client startup fails), and `kvcs-lowlevel` run in `DFS` mode and skip `LOCAL_DISK` offload, while unsupported values fail startup. Note that setting the effective adapter to `kvcs-lowlevel` automatically forces `distributed_storage_backend` and overrides `MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR`, so unset both `MOONCAKE_DFS_FS_ADAPTER` and `MOONCAKE_DISTRIBUTED_FS_TYPE` (or clear `kvcs-lowlevel`) when switching to local SSD offload. See [Object Storage Offload](../object-storage-offload.md) for full adapter setup.

---

## Eviction

### Write-time eviction

For `bucket_storage_backend`, `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY` defaults to `lru`. With `lru` or `fifo` active, whenever a write would exceed a disk's effective quota (`MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST` entry if set, otherwise `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE`, defaulting to 90% of that disk's physical capacity when `<= 0`) or `MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES`, the backend evicts buckets on that disk before writing the new bucket.

| Policy | Behavior |
|--------|----------|
| `lru` | Evict the least recently read bucket first (default) |
| `fifo` | Evict the oldest bucket first |
| `none` | No eviction; no 90% default quota is synthesized, and writes fail or offload stops when the disk is full, an explicitly configured positive per-disk quota (`MAX_TOTAL_SIZE` / `MAX_TOTAL_SIZE_LIST`) would be exceeded, or the aggregate `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES` / `MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT` limit (minus one bucket's headroom) is reached |

Eviction is two-phase: the bucket is removed from metadata and master is notified first, then in-flight reads are drained before files are deleted.

**`MAX_TOTAL_SIZE` vs `MAX_PHYSICAL_BYTES`**

`MAX_TOTAL_SIZE` bounds a *logical* in-memory counter (object payloads, keys, and bucket metadata). Because bucket eviction removes whole buckets at a time and the counter does not include filesystem block rounding or files awaiting deletion, it can undercount actual disk consumption. `MAX_PHYSICAL_BYTES` instead tracks *real* on-disk bytes (`du`-equivalent) under each configured path as a best-effort threshold (using cached directory scans plus estimated incoming bucket sizes), so prefer it when targeting a physical limit — most importantly a Kubernetes `emptyDir` with a `sizeLimit`, which the kubelet enforces by actual `du` usage.

Because `MAX_PHYSICAL_BYTES` is enforced independently on each configured offload root directory (see {ref}`Multiple disks <ssd-offload-multiple-disks>`), budget it **below** each root's share of the volume to leave headroom for cached scans, block rounding, and in-flight writes (for example, comfortably below `sizeLimit / N` when `N` roots — such as `N` ranks with one directory each — share one volume, or below disk capacity when each root has its own disk).

The two limits are independent and may be combined — eviction fires when either would be exceeded. `MAX_PHYSICAL_BYTES` only takes effect when an eviction policy is active (`fifo`/`lru`); with `none`, eviction never runs.

---

### Proactive watermark eviction

When `MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION=true`, the FileStorage heartbeat asks the backend to check local-disk usage every `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS` seconds. If usage exceeds `MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO`, the backend evicts toward `MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO`.

| Backend | Behavior |
|---------|----------|
| `bucket_storage_backend` | Reuses `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY` (`lru` by default); setting it to `none` makes watermark eviction a no-op |
| `file_per_key_storage_backend` | Requires `MOONCAKE_OFFLOAD_ENABLE_EVICTION=true`; reuses the FIFO file eviction queue and recovered keys from startup metadata scan |
| `offset_allocator_storage_backend` | No-op for background heartbeat watermark eviction; use write-time FIFO eviction (`MOONCAKE_OFFSET_EVICTION_POLICY=fifo`) instead |

The watermark ratios apply to each backend's quota. For `bucket_storage_backend`, each disk uses its matching entry from `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST` if set, otherwise `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE`; only when an eviction policy (`fifo` or `lru`) is active and that disk's configured quota is `<= 0` does it default to 90% of that disk's physical capacity. With several disks configured, each disk is checked against its own quota and evicted toward the low watermark independently. For `file_per_key_storage_backend`, the underlying file backend uses its storage quota, which defaults to 90% of the physical disk capacity in SSD offload mode.

For watermark eviction, the real client notifies the master before deleting local files. If the notification fails, the selected files remain tracked locally and are retried by a later heartbeat.

(ssd-offload-reclaim)=
### Reclaim of removed objects

Removing an object on the master (remove, remove by regex, remove all, lease or TTL expiry) drops only its metadata. With `bucket_storage_backend`, the real client reclaims the disk space itself:

- Every `MOONCAKE_OFFLOAD_RECLAIM_INTERVAL_SECONDS`, the heartbeat asks the master about the next share of stored keys, sized so that all keys are checked about once per `MOONCAKE_OFFLOAD_RECLAIM_CYCLE_SECONDS`. A pass stops after about 2 seconds and the next one continues where it stopped, so the heartbeat is never held up for long.
- On the next tick, a bucket whose keys the master no longer has is deleted. A bucket that still holds one live key keeps all its bytes until it is fully dead or evicted.
- When a removed key is put again and offloaded to the same real client, its stale copy is dropped and the new value is written.
- Nothing is reclaimed while the real client re-registers its objects with the master, for example after the master lost its segment.

If the offload directory already holds objects when the real client starts, reclaim stays off for the lifetime of that process, and the client logs `Reclaim of removed objects is disabled: the offload directory was not empty at start`. Space from objects removed in that time is freed only by eviction, or by reclaim after the client restarts on an empty directory.

---

## Example

### Single-node example

The following example starts a master and a real client on a single machine.

#### Environment

- Machine IP: `192.168.1.10`
- RDMA device: `mlx5_0`
- SSD mount point: `/nvme`
- Memory pool size: 4 GB (smaller than the total data written, since this example enables `--offload_on_evict=true`)

#### Start the master

```bash
mooncake_master \
    --rpc_port=50051 \
    --enable_offload=true \
    --offload_on_evict=true \
    --promotion_on_hit=true \
    --promotion_admission_threshold=2
```

#### Start the real client (new terminal)

```bash
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/nvme/mooncake_offload
export MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=bucket_storage_backend
export MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=$((200 * 1024 * 1024 * 1024))  # 200 GB
export MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES=$((200 * 1024 * 1024 * 1024)) # optional; per-rank dir: per-rank cap
export MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS=500 # optional
export MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru

mooncake_client \
    --master_server_address="192.168.1.10:50051" \
    --host="192.168.1.10" \
    --device_names="mlx5_0" \
    --port=50052 \
    --protocol="rdma" \
    --metadata_server="P2PHANDSHAKE" \
    --global_segment_size="4GB" \
    --enable_offload="true"
```

(ssd-offload-two-node-example)=

### Two-node example

Suppose Node A (`192.168.1.10`) runs the master and a real client, and Node B (`192.168.1.11`) runs a second real client. Both real clients must point to the same master and advertise their own externally reachable IP (not `127.0.0.1`):

```bash
# Node A — runs the master and its own real client (--host is Node A's reachable IP)
mooncake_master --rpc_port=50051 --enable_offload=true &

export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/nvme/mooncake_offload
mooncake_client \
    --master_server_address="192.168.1.10:50051" \
    --host="192.168.1.10" \
    --device_names="mlx5_0" \
    --protocol="rdma" \
    --metadata_server="P2PHANDSHAKE" \
    --port=50052 \
    --global_segment_size="4GB" \
    --enable_offload="true"
```

```bash
# Node B — real client only; points to the master on Node A (--host is Node B's reachable IP)
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/nvme/mooncake_offload
mooncake_client \
    --master_server_address="192.168.1.10:50051" \
    --host="192.168.1.11" \
    --device_names="mlx5_0" \
    --protocol="rdma" \
    --metadata_server="P2PHANDSHAKE" \
    --port=50052 \
    --global_segment_size="4GB" \
    --enable_offload="true"
```

---

## Notes

- `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` must be an absolute path to an existing, writable directory. Symbolic links and paths containing `..` are rejected. For multi-disk paths and per-client directory ownership rules (including `bucket_storage_backend`'s exclusive `flock`), see {ref}`Multiple disks <ssd-offload-multiple-disks>`.
- On real client restart, `bucket_storage_backend` and `file_per_key_storage_backend` scan existing SSD metadata and report it to the master automatically; `offset_allocator_storage_backend` recovers persisted metadata only when `MOONCAKE_OFFSET_PERSIST_MODE` is `relaxed` or `strict` (default `disabled` truncates the file).
- Eviction only notifies the master and deletes local files; objects replicated on other nodes are unaffected.
- Each machine requires its own real client process with externally reachable `--host` and `--port`; see {ref}`Two-node example <ssd-offload-two-node-example>` above.

---

## Benchmarking local storage backends

Run the standalone benchmark from the build directory. For example, to measure
concurrent Bucket reads across two disks on Linux, use

```bash
./mooncake-store/benchmarks/storage_backend_bench \
    --backend=bucket --test=concurrent_load --num_threads=4 \
    --storage_path=/mnt/nvme0,/mnt/nvme1 --cache_mode=fadvise_dontneed
```

Each test creates a private `mooncake-bench-*` directory under each root and
prints its path. Only these directories are cleaned up. Use `--skip_cleanup`
to keep them for inspection. Only Bucket accepts multiple roots.

- `buffered` is the default and may measure page cache performance.
- `fadvise_dontneed` flushes benchmark files and requests page eviction before
  the read workload. Eviction is advisory and warmup can repopulate the cache.
- `drop_cache_external` requests a **system-wide** Linux cache drop and requires
  permission to write to `/proc/sys/vm/drop_caches`.
- `direct` requires a build with io_uring and a runtime that permits it. Bucket
  uses aligned direct data writes by default. To select packed writes, set
  `MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=packed`. Packed writes require
  `--use_uring=true` (off by default) or `--cache_mode=direct`. FilePerKey
  writes are buffered, so use a read workload such as `--test=load` with
  direct mode.

For OffsetAllocator, `--test=restart` enables relaxed persistence so the
backend checkpoints its index on clean shutdown. Other tests keep the default
persistence setting.

Use `--test=concurrent_offload` with `--num_threads=N` to measure concurrent
writes across disjoint key ranges (for example, bounded concurrent Bucket
writes or multi-disk parallel writes). OffsetAllocator requires
`--num_threads=1` for `concurrent_offload`, and `--test=all` does not run
`concurrent_offload` automatically.

`load` and `concurrent_load` stay `sequential` by default unless `--pattern` is
explicitly passed. Supported `--pattern` values are `sequential`, `uniform`,
`zipf` (requires `--zipf_skew > 0`), and `scattered`, which strides by
`--batch_size` across pre-populated batches so each read batch spreads across
distinct buckets and disks. Unknown `--pattern` values and
`--flush_between_ops=true` (unimplemented) fail fast during validation.

In `mixed_rw`, OffsetAllocator defaults to one writer because it requires
serialized writes. Use `--write_threads=0` for a read-only run. The other
backends default to two writers. Readers and writers use separate keys.
Pass `--duration_sec=T` (`> 0`, default `0`) to run all `mixed_rw` readers and
writers over a shared time-bounded window instead of a fixed `--num_operations`
per thread, avoiding a solo tail when readers and writers run at different
speeds. Even in duration mode, `--num_operations` still sizes the pre-populated
read set (`num_operations * batch_size * (read_threads + write_threads) / 2`
keys; with default `num_operations=1000`, `batch_size=32`, `value_size=128 KiB`,
`read_threads=8`, and `write_threads=2`, pre-population uses ~19.53 GiB of the
default 20 GiB `--capacity_gb`), so reduce `--num_operations` or increase
`--capacity_gb` to leave room for writers and backend overhead. In duration
mode writers generate monotonically increasing keys above the pre-populated read
set, and total **logical payload** bytes (`value_size`, including pre-populated
keys, excluding keys, metadata, and backend alignment padding such as aligned
Bucket writes) are bounded by `--capacity_gb`. The run fails if the logical
payload budget is exhausted, if a backend I/O error stops the run early, or if
an enabled reader or writer group executes zero operations. Pass
`--write_rate_mbps=R` (`> 0`,
default `0` = unlimited) to pace aggregate write throughput evenly across
writer threads in `mixed_rw`, `offload`, or `concurrent_offload`
(`--duration_sec` is only supported with `mixed_rw`, `--write_rate_mbps` is not
supported with `--run_all`/`--backend=all`, and unsupported combinations fail
fast).
For `churn`, choose a `--fill_ratio` in (0, 1] large enough to store one value.
When random sampling selects a key more than once in a batch, throughput counts
the bytes submitted for that key once. Neither `mixed_rw` nor `churn` verifies
value contents. Use `load`, `concurrent_load`, `offload` or
`concurrent_offload` for sampled readback verification. With `--verify_rate=N`,
sampling starts at the first measured operation and continues every N
operations.

The benchmark exits with a nonzero status on I/O errors, including cache
preparation failures and refused aligned direct writes. Normal Store offload
retains its buffered fallback.
Discard results from failed runs. Failed operations do not contribute latency
samples.

## Troubleshooting

### SSD offload is not triggering

- Confirm `--enable_offload=true` is passed to both `mooncake_client` and `mooncake_master`. Both binaries define the same gflags boolean; hyphenated aliases may work, but the underscored spelling matches the source.
- Check that `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` points to an existing, writable directory. If the path is invalid, real client setup fails during `FileStorageConfig::Validate()`.
- Check the offload trigger mode: with the default `--offload_on_evict=false`, eligible objects are queued at `PutEnd` without waiting for memory pressure; with `--offload_on_evict=true`, offload runs only when memory eviction selects objects, so a large `--global_segment_size` relative to written data may never trigger eviction.
- If `--offload_on_evict=true` is set, verify OpLog (`--enable_oplog=true`) is not also enabled on the master — see the warning under [Master Offload Parameters](#master-offload-parameters).
- In mixed deployments where only some clients enable SSD offload, confirm that objects place at least one DRAM replica on an offload-enabled client: the master queues offload work only to clients that own a source memory replica and does not route objects to a different SSD owner.

### "Permission denied" or "No such file or directory" on the storage path

- Ensure the directory exists before starting the client: `mkdir -p <path>`.
- Confirm the process user has read/write access to the directory.
- Symbolic links and paths containing `..` are rejected — use an absolute, canonical path.
- The path must already exist and must be a directory. Passing a regular file path also causes setup to fail.

### "Failed to register buffer with UringFile" warning in logs

This warning appears when `MOONCAKE_OFFLOAD_USE_URING=true` and the io_uring fixed-buffer registration fails. The most common cause is that `MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES` exceeds the process's locked-memory limit (`RLIMIT_MEMLOCK`). io_uring requires the registered buffer to be pinned in physical memory, which counts against this limit.

Check the current limit:

```bash
ulimit -l        # in KB; "unlimited" means no cap
```

To raise it for the current session:

```bash
ulimit -l unlimited
```

To raise it permanently, add the following to `/etc/security/limits.conf`:

```
* soft memlock unlimited
* hard memlock unlimited
```

Alternatively, reduce `MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES` to a value within the existing limit. Note that the warning does not abort startup — the client falls back to non-fixed-buffer I/O — but performance may be lower than expected.

### `action=disk_fence` in the logs: the SSD tier stopped on a disk error

A client fences its SSD tier when a disk call fails in a way that retrying cannot fix. It decides on the first failure, from the errno of the failed call:

- `ENODEV`, `ENXIO`, `EROFS`, `ESHUTDOWN`: fence at once.
- `EIO` and similar device errors: check the filesystem first (`syncfs` unless the failed call was a read, then `fstat` on each offload directory), and fence only if the check also fails. A single bad file on a healthy filesystem does not fence.
- Anything else, including `ENOSPC`: no fence.

After a fence, the client stops reading from and offloading to that disk, hands its queued offload tasks back to the master, and unmounts its `LOCAL_DISK` segment so the master stops handing out its disk replicas. The memory segment and other clients keep working. The fence lasts until the client restarts; the gauge `mooncake_ssd_disk_fenced` is `1` while it holds. Fix or replace the disk, then restart the client. With several disks in `storage_filepath`, the filesystem check covers every disk, and one dead disk fences the whole SSD tier of that client.

Only `bucket_storage_backend` (the default) reports disk errors; with the other backends the fence never triggers.
