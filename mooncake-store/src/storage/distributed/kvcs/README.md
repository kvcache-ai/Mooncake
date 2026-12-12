# KVCacheStore Low Level backend

Select this backend with `MOONCAKE_DFS_FS_ADAPTER=kvcs-lowlevel`. Mooncake
Master remains the sole authority for object existence, size, replica identity,
and commit state. Clients read the COMPLETE DFS replica returned by Master and
then access KVCS through the node-local EFC. Mooncake does not query KVCS to
reconstruct metadata and does not keep a second client-side metadata cache.

The data path reuses the existing DFS `BatchWrite` and `BatchRead` entry points
and the shared `ObjectStorageAdapter` contract. EFC is deployed independently;
Mooncake neither starts it nor infers enablement from the socket.

## Initial scope

The initial implementation supports one configured KVCS target and one KVCS
value per Mooncake object. Mooncake treats that target as one DFS replica and
does not inspect its internal topology or replication. Multiple targets are
rejected during initialization.

The value must be nonempty and no larger than
`MOONCAKE_KVCS_MAX_VALUE_SIZE` (4 MiB by default). Oversize values are rejected
before provider I/O. The initial configuration is single-tenant, and the
adapter maps each logical key to one printable provider key.

Supported operations are Put, Get, Upsert, single-key Remove, and BatchRemove.
Upsert reuses Mooncake's existing Master state machine; at the adapter boundary
it is Delete followed by the insert-only KVCS Put. Replacement is not atomic:
if Put fails after Delete, the previous provider value is not restored.

Remove and BatchRemove first use the existing Master metadata removal, then
delete only the keys whose metadata removal succeeded. A provider delete error
is returned but does not recreate Master metadata, so an unreachable provider
value can remain until a later write pre-deletes the same key or KVCS reclaims
it. RemoveByRegex and RemoveAll return `NOT_SUPPORTED` because the Low Level
interface does not provide the required listing and conditional bulk-delete
contract.

Reads use the object size stored in Master metadata and reject a shorter or
longer KVCS value. An explicit KVCS `OBJECT_NOT_FOUND` conditionally removes
only the observed DFS `ReplicaID`; a timeout or other provider failure leaves
metadata unchanged. Put and Upsert finalization use the existing Mooncake
paths, with no KVCS-specific finalization retry or client-side uncertain-key
index.

The SDK is optional at build time. Without it, other storage backends still
build and explicit KVCS initialization returns `NOT_SUPPORTED`. KVCS-enabled
builds require SDK 0.6.0 or newer because capacity management uses the Low
Level `kvcs_ll_mp_stat` API introduced in 0.6.0. CMake enforces this minimum
through `pkg-config`.

## Configuration

The target comes from `MOONCAKE_KVCS_EFC_CONFIG` when set. The YAML file must
contain exactly one entry:

```yaml
mountpoints:
  - mountpoint_index: 1
    mountpoint_id: example-target
```

Otherwise Mooncake uses the single target in `KVCS_MOUNTPOINTS_JSON`; when that
deployment variable is absent, the defaults are index `1` and mountpoint ID
`kvcachestore-default`.

| Setting | Default |
| --- | --- |
| `MOONCAKE_KVCS_EFC_CONFIG` | unset |
| `MOONCAKE_KVCS_EFC_SOCKET` | `/var/run/kvcs/efc-grpc.sock` |
| `MOONCAKE_KVCS_MAX_VALUE_SIZE` | 4 MiB |
| `MOONCAKE_KVCS_MAX_KEY_SIZE` | 1024 bytes |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 8 |
| `MOONCAKE_KVCS_GET_WORKERS` | 32 |
| `MOONCAKE_KVCS_SET_WORKERS` | 4 |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 8 |
| `MOONCAKE_KVCS_READ_WINDOW` | 8 |
| `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` | 30000 ms |
| `MOONCAKE_KVCS_SYNC_WRITE` | false |

By default puts only reach KVCS through the offload pipeline (DRAM
eviction): they follow the caller's `dfs_replica_num` (default zero), which
lowers put latency but leaves a durability window until the offload
heartbeat writes the data. Set `MOONCAKE_KVCS_SYNC_WRITE=true` to opt into
forcing a DFS replica on every put so the data is on KVCS before Put
returns; a caller that explicitly requests DFS replicas still writes them
synchronously in either mode.

The three worker settings size pools inside the KVCS low-level SDK client
(EFC), not DFS and not the Mooncake store server: GET dispatches read ring
I/O, SET dispatches write ring I/O, and SIMPLE runs existence and layout
queries. The SDK itself defaults to 4/4/2; Mooncake overrides them, because
the generated config always carries a value and leaving it at one serializes
a client the SDK expects to overlap four reads on.

The Mooncake adapter that owns the client keeps a read window apart from
those workers, set by `MOONCAKE_KVCS_READ_WINDOW`: it dispatches that many
sub-batches at a time, and each SDK call carries at most
`MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` keys. The two layers therefore have two
defaults, 32 ring Get workers and a window of eight. Cold 720 KiB
reads from 16 processes measured 3259/3558/3366/2996 MiB/s on the bare SDK at
16/32/64/128 Get workers, and 3177/3212/3046/2886 MiB/s through Mooncake, so
32 is the knee and raising `MOONCAKE_KVCS_GET_WORKERS` further adds shm while
losing bandwidth. The window keeps the ring fed while a completed sub-batch
is delivered, and it reserves no shm. Retune the workers when the EFC exposes
more or fewer rings; setting the Get worker count to zero retains the SDK's
disabled GET behavior.

One process should keep several reads in flight. The Python binding releases
the GIL inside `batch_get_into`, so threads in one process are concurrent
calls. On the same cold read, 16 processes with four threads of four keys
each reached a higher median than 16 processes issuing one 16-key call
(3417 MiB/s versus 3207 MiB/s); eight threads of two keys did not improve on
four. That concurrency is the caller's. `MOONCAKE_KVCS_READ_WINDOW` stays 8
because it counts SDK sub-batches inside one call, not application threads.

The defaults are sized for throughput, which costs IOV shm: every worker
reserves `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` times
`MOONCAKE_KVCS_MAX_VALUE_SIZE`, and the adapter logs the resulting total at
startup. With the defaults that is 1408 MiB across 44 workers. The adapter read
window reserves nothing here. Lower the worker counts, the batch depth, or the
value ceiling on deployments with a smaller shm budget.
`MOONCAKE_KVCS_MAX_VALUE_SIZE` is a split threshold as well as a shm input:
objects above it take the manifest path, so raising it trades shm for
fewer split writes rather than for read bandwidth.

Completed sub-batches release matching in-flight DFS readers without waiting
for unrelated sub-batches. Each consumer is validated and scatter destinations
are filled before completion is published. A request that needs a slow object
still waits for that object; this is not a completed-value cache. Overlapping
destination buffers retain ordinary batch I/O. A read batch captures one
absolute `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` deadline before dispatch; queueing
and subsequent SDK sub-batches consume the same budget. Reads that expire
before reaching the SDK return `RPC_TIMEOUT` without accessing their output
buffers. Already accepted SDK reads are drained before returning, including
when a completion callback throws, so the deadline does not bypass buffer
lifetime requirements.

## Capacity source

Master calls the KVCS SDK 0.6.0+ `kvcs_ll_mp_stat` API and selects the entry
whose `index` and `id` match the configured target. Its `used_bytes` and
`total_bytes` are published through the existing `DfsUsageSnapshot`. DFS
remains the single place for watermark configuration, metrics, scheduling, and
eviction decisions; KVCS does not introduce a second capacity model.

`kvcs_ll_mp_stat` is a synchronous, uncached EFC control-plane RPC. Mooncake
therefore calls it only from the existing periodic capacity refresh worker,
not from the read or write path. A missing or duplicate target, an SDK/RPC
error, `total_bytes == 0`, or `used_bytes > total_bytes` makes capacity unknown.
The last successful value is cleared so stale capacity cannot drive a later
decision. When usage exceeds `MOONCAKE_DFS_EVICTION_HIGH_WATERMARK`, Master
uses the existing eviction index and its lease, pin, and managed-weight checks
to remove eligible KVCS DFS metadata until the logical bytes selected cover
the distance to `MOONCAKE_DFS_EVICTION_LOW_WATERMARK`. It then deletes those
logical keys through the same KVCS Low Level driver and commits the metadata
change under the same key lock, so a concurrent Put/Upsert cannot publish a
replacement between them. A failed provider delete leaves metadata unchanged
for the next refresh to retry. A later capacity refresh confirms the physical
watermark; if provider accounting includes non-Mooncake data, or too little
Mooncake data is eligible, usage can remain above the low watermark.

This first stage reuses the existing memory eviction index. An automatic KVCS
watermark candidate must therefore have both a completed memory replica and a
completed KVCS DFS replica, which matches the HiCache configuration validated
for this change. DFS-only KVCS objects are not selected by automatic watermark
eviction yet.

Automatic KVCS watermark eviction is disabled when OpLog durability is enabled
because provider deletion is not yet tied to the durable metadata finalizer.

Deployments should configure the KVCS GC watermark to 100%. Current KVCS
cannot fully disable automatic GC, so this only makes provider-side deletion
very unlikely; it is not a correctness guarantee. If KVCS removes a value,
the explicit Get miss reconciliation above removes the stale Mooncake replica.
When KVCS provides a way to disable automatic GC, a full provider should fail
writes and Mooncake can drive deletion through its DFS watermark mechanism.
