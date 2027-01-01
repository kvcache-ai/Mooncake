# DataManager

DataManager manages the replicas held by a native Mooncake Store P2P peer.
It allocates blocks, serves local and remote I/O, and moves replicas between
local DRAM and SSD tiers. The P2P master tracks nodes, segments, and replica
locations for routing. Each peer manages the bytes for its own replicas and
uses the [Transfer Engine](../../../transfer-engine/index.md) for network transfers.

The P2P client service uses `DataManager` for local reads and writes, lookup
and deletion, replica enumeration, and peer transfer protocols.

## Component relationships

![DataManager component relationships](data-manager-components.svg)

`ParseDataManagerOptions()` turns the tier JSON into `DataManagerOptions`.
`DataManager::create()` initializes the local storage pools from those settings.
`DataManager` coordinates request handling, key registration,
peer leases and I/O. Each `TilerManager` owns a `BlockIndex` for replica visibility
and a `BlockPool` for physical allocation. For remote I/O, `TransferCoordinator`
submits batches to Transfer Engine.

`EventCenter` delivers commit and access events to the background consumers.
The consumers use read heat, movement state, and tier placement to decide
what to enqueue. `MigrationEngine` applies those commands to the source and
destination tiers and delegates copying to `P2PLocalCopyEngine`. The
allocation-failure path calls `EvictEngine` to reclaim space on the target
tier.

## Logical tiers and physical storage

Each entry in `tiers[]` defines a logical tier, managed by a
`TilerManager`. The tier has a UUID, priority, master segment, and
`BlockIndex`. Its block pool can span multiple physical targets. A DRAM
tier can contain several arenas, and an SSD tier can contain several files.
Targets in the same tier share placement and reclamation policy. Several
logical tiers can use the same media type with different priorities or NUMA
layouts.

```text
DataManager
  +-- DRAM tier / UUID A / BlockIndex A
  |     +-- DRAM block pool: arena 0, arena 1
  +-- SSD tier / UUID B / BlockIndex B
        +-- SSD block pool: file 0, file 1
```

The pool rotates allocations across physical targets and tries another target
when one is full. The allocation-failure policy determines whether the peer
attempts tier-local reclamation, how long it waits, and how many rounds it
retries. Allocator metadata budgets apply to each physical target.

## Block lifecycle and visibility

A pool allocates a `MutableBlock` for writing. Completing it produces a
`CompletedBlock`, and inserting it into the tier's `BlockIndex` makes the
replica visible. Lookup returns an immutable snapshot that keeps the underlying
block alive while a reader or a transfer uses it. A physical block can expose a
Transfer Engine address when its memory is registered. SSD handles access file
extents through positional I/O.

`BlockRegistry` tracks the canonical registration for a key. A registration
can have replicas on multiple tiers. Deleting and recreating a key changes its
registration identity, and a block ID distinguishes reused physical slots.
Asynchronous operations use these identities to reject stale work.

Each tier's `BlockIndex` owns replica visibility and victim ordering. The
ordered implementation supports `lru`, `multi_lru`, and `tinylfu_lru`.
Victim selection returns weak tokens, and removal validates the block ID.
See the [BlockIndex interface](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/include/client/data_manager/block_index.h) for publication, lookup, and removal contracts.

With `tinylfu_lru`, a background worker scans the index in batches after
frequency estimates decay. It can demote entries to a colder band within
the same tier, changing eviction order without moving replica data.

## Local and peer I/O

A local put allocates a block, writes the slices, and commits the replica.
The returned task handle tracks completion. The caller keeps the slice
buffers alive until the operation completes.

The P2P client supports two peer transfer directions:

| Direction | Remote write | Remote read |
| --- | --- | --- |
| Reverse (default) | The destination peer pulls data from buffers supplied by the requester and commits its local block. | The owner sends data to the requester's buffers. For an SSD source, the owner first copies the block into registered DRAM. |
| Forward | The requester reserves space with `pre_write`, transfers data, and calls `write_commit` or `write_revoke`. | The requester obtains an address with `pin_key` and initiates the transfer. A lease keeps the source alive. The selected replica must be addressable by Transfer Engine. |

Both remote write paths require an addressable destination. If allocation
fails, the request can return `NO_AVAILABLE_HANDLE`. Background movement
can place committed replicas on SSD later. Reverse reads keep both the
source snapshot and any staging block alive through transfer completion.
Staging is temporary and does not publish a DRAM replica.

Local commit and master metadata updates have separate failure paths.
DataManager reports replica changes through metadata callbacks, and the peer
can request route correction when a routed replica is unavailable locally.

## Tier movement and reclamation

Commit and access events feed the background movement policies. Offload
checks the source tier's high watermark and uses its index to select cold
blocks. The selected block can be older than the one that triggered the event.
Onboard evaluates read heat to select blocks for promotion. The
`FrequencyTracker` decays read heat over time, the `MovementTracker`
applies cooldown and minimum residency, and the `TierGraph` defines eligible
routes between logical tiers.

`MigrationEngine` executes replication and migration. Replication keeps the
source. Migration removes it after the destination is visible and final
identity checks pass. The engine verifies the canonical registration and
source block before copying and revalidates them before publishing the result.
It batches work by route, item count, byte threshold, and queue age.
Concurrency limits apply per route and destination logical tier. Transient
failures receive bounded retries for the failed items.

`EvictEngine` reclaims space within a tier independently of migration.
Under allocation pressure, it can remove the sole replica before offload
completes. The `reclaim_destroyed_sole_replica` metric records that outcome.
Retention under sustained writes depends on available headroom and the rate
at which offload can move blocks.

### Offload

Offload runs in the background after a commit. Periodic maintenance also
checks each tier for offload opportunities. Each check can enqueue at most
one migration.

```text
Commit on source tier
    |
    v
Source usage at or above the high watermark? -- no --> End
    | yes
    v
Scan cold candidates in the source BlockIndex
    |
    v
Can a candidate use a slower route and pass movement gates?
    | no candidate --> End
    | yes
    v
Enqueue migration; worker validates registration and source block ID
    |
    v
Destination already has a matching replica? -- yes --+
    | no                                             |
    v                                                |
Allocate, copy and complete destination block        |
    |                                                |
    v                                                |
Revalidate source and publish destination replica    |
    |                                                |
    v                                                v
Remove source replica and report the replica changes
```

The movement gates cover in-flight work, cooldown, and minimum source
residency. If the request is stale or expires, the worker discards it.
An allocation or copy failure leaves the source in place.

### Evict

Eviction can run on the allocation path when the target tier runs out of
space. The allocation policy bounds the number of reclaim rounds and sets
one deadline for the whole loop.

```text
Allocate on target tier
    |
    v
Out of space, eviction enabled, and reclaim budget available?
    | no --> Return allocation result
    | yes
    v
Select victims from that tier's BlockIndex
    |
    v
Skip stale victims; detach matching replicas under the mutation guard
    |
    v
End round at byte target, end of candidates, or deadline
    |
    v
Report replica removals and measure bytes actually freed
    |
    v
Retry allocation on the same tier
    |
    v
Still out of space with rounds and time remaining?
    | yes --> Start another reclaim round
    | no  --> Return allocation result
```

A detached block can still occupy pool space while an active reader or lease
holds it. Detaching the only replica removes the key from the available set.

### Onboard

Onboard uses read heat to promote an accessed replica to an eligible faster
tier in the background.

```text
Read records heat and emits an access event
    |
    v
Onboard enabled, event valid, and read heat high enough? -- no --> End
    | yes
    v
Eligible faster addressable tier without the replica
and movement gates pass? --------------------------------- no --> End
    | yes
    v
Enqueue movement; worker validates registration and source block ID
    |
    v
Allocate, copy and complete destination block
    |
    v
Revalidate source and publish destination replica
    |
    v
Keep the slower replica
```

Onboard always retains the source replica. Configuration validation rejects
`tier_placement.onboard_keeps_source` set to `false`.

## Transfer lifetime and shutdown

`TransferCoordinator` owns transfer batches until their backend tasks reach
terminal states. Timeouts can require draining outstanding I/O, so buffers
must remain valid while the backend can still access them. `stop()` blocks
new operations, handles queued work, and drains active work. `destroy()`
then releases the tiers and reports their removal through metadata callbacks.

## SSD durability and restart recovery

An SSD pool manages extents in files. With `fsync_on_commit` enabled, commit
performs a durability barrier for the file bytes. DataManager initializes its local
indexes and allocator state empty, so retained bytes alone cannot recover
key-to-extent mappings after a peer restart. Master metadata recovery and
peer re-registration are separate from local SSD index recovery.

## Configuration and source

Enable the native P2P backend with the CMake option `-DWITH_STORE_P2P=ON`.
The default file `conf/data_manager.json` configures a single DRAM tier.
To use DRAM and SSD together, supply a different file or inline JSON through
`tiered_backend_config`. The client loads one configuration. Cross-node I/O
requires DRAM registration with Transfer Engine, which is enabled by default.

- {ref}`Tiered storage configuration and allocator node capacity <store-p2p-tiered-storage>` in the [configuration reference](../../../../deployment/store-p2p/configuration.md)
- [Full DRAM and SSD configuration example](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/conf/data_manager_full_example.json)
- [DataManager interface](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/include/client/data_manager.h)
- [DataManager implementation](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/src/client/data_manager.cpp)
- [Storage components](https://github.com/kvcache-ai/Mooncake/tree/P2P-Mooncake-Store/mooncake-store-p2p/src/client/data_manager)
- [Component tests](https://github.com/kvcache-ai/Mooncake/tree/P2P-Mooncake-Store/mooncake-store-p2p/tests/data_manager)

### Optional KVCS cold tier

Build with `-DWITH_STORE_P2P=ON -DWITH_STORE_P2P_KVCS=ON` and make
`kvcs=1.0.2` visible to `pkg-config`. The optional KVCS build also requires
OpenSSL Crypto. Only opted-in Real Peers need
`libkvcs.so.1` from SDK 1.0.2 revision `69941ac9` on their loader path.
The Master and Dummy-only processes do not load the SDK.

Set `kvcs_enabled` in the Real Peer's startup configuration to opt in; it
is off by default. For example, set `MC_RUNTIME_CONFIG` to
`{"kvcs_enabled":true}` or add that member to the existing Peer configuration.
Change the configuration and restart the Real Peer to enable or disable KVCS.
`GET /kvcs/config` reports the effective state as `{"enabled": ...}`.
`GET /config` returns only the live read and write configuration, which can be
posted back to `/config/update`. Including `kvcs_enabled` in that update is
rejected, even if its value is unchanged. The Master requires no KVCS
configuration or additional RPCs. Dummy clients keep their existing interface.

All participating Peers use the same backend and `MOONCAKE_KVCS_NAMESPACE`
(default `default`, up to 64 bytes). `MOONCAKE_KVCS_EFC_SOCKET` defaults to
`/var/run/kvcs/efc-grpc.sock`. `MOONCAKE_KVCS_MOUNTPOINT_INDEX` defaults to `1`
and accepts a `uint32` index. Verify that the mount can read and write before
enabling the tier.

| Variable | Default | Range | Effect |
| --- | ---: | --- | --- |
| `MOONCAKE_KVCS_COLD_TIMEOUT_MS` | 100 | 1–30000 | Foreground cold-phase waiting budget across the entire logical request |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 64 | 1–64 | SDK key slots per GET/PUT ring; also bounds the operation batch sizes |
| `MOONCAKE_KVCS_READ_KEYS_PER_BATCH` | 1 | 1–MAX | Physical keys per GET batch |
| `MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH` | 16 | 1–MAX | Physical keys per PUT batch |
| `MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH` | 50 | 1–MAX | Physical keys per Query batch and slots per Query ring |
| `MOONCAKE_KVCS_IO_WORKERS` | 128 | 1–128 | Application GET batch window |
| `MOONCAKE_KVCS_WRITE_WORKERS` | 4 | 1–128 | Application PUT batch window |
| `MOONCAKE_KVCS_QUERY_WORKERS` | 128 | 1–128 | Application Query batch window |
| `MOONCAKE_KVCS_GET_WORKERS` | 64 | 1–128 | SDK GET workers in the data client |
| `MOONCAKE_KVCS_SET_WORKERS` | 4 | 1–128 | SDK SET workers in the data client |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 32 | 1–128 | SDK SIMPLE workers in the Query client |

The application windows and SDK workers are separate settings. The GET/PUT
client allocates `MAX_KEYS_PER_BATCH` slots even when it submits smaller batches.
Lower `MAX` together with any operation batch sizes that exceed it to reduce SHM
capacity needs. Size SHM for the target workload and SDK configuration. Invalid
tuning or SDK startup failure leaves ordinary P2P available.

#### Ownership and object lifetime

The Master owns ordinary route metadata. KVCS owns its physical objects and
eviction. A namespace must be used only with immutable cache keys: the same
logical key must always mean the same bytes. Use a new namespace or key if the
model, serialization, or key semantics change. Ordinary Remove, replica expiry,
and Master restart do not delete cold data. There is no full-space scan,
separate cold index, or reserved cold placement.

For each committed business write, the Real Peer may enqueue a weak identity
for the committed block. Inline event delivery, saturation, expiration, or an
unavailable source may drop cold work. The background stage checks the original
identity and `BlockId`, reads the committed Host snapshot into owned memory,
releases the snapshot, and submits SDK I/O. Migration and replication commits
are not cold write sources. Cold copy-back supports only CPU-accessible
memory. Dummy reads reuse the client's validated shared-memory mapping. With
KVCS enabled, direct RealClient registration requires a live `ShmHelper`
allocation. The caller must keep the actual write ranges registered and
writable throughout the synchronous read, without unregistering, freeing or
reusing those buffers before it returns. Cold copy-back checks the destination
capacity and the requested SHM range, not Transfer Engine registration identity.

The physical root is `mc1:<hex namespace>.p2p-v2-<hex SHA-256(logical key)>`,
using lowercase hex and hashing the logical key bytes. Cold keys are nonempty
and at most 4096 bytes. Objects up to 4 MiB occupy the root value. Objects larger than 4 MiB and up to 64 MiB use
zero-based `.part_N` suffixes with 4 MiB per full part. The `.meta` suffix
stores the total length as an eight-byte little-endian integer and is published
only after all parts are written or verified. The SDK's Query reports presence,
not length. Exists checks the root for a single value and checks all parts for
an object with a valid manifest. GetSize returns the manifest length for a
multipart cold object only while all its parts are present. For a cold-only
single value, GetSize returns `NOT_IMPLEMENTED` (-2) without reading the payload;
Exists still returns true. Ordinary GetSize is unchanged. GET takes the actual
length from the SDK for a single value and validates each part against the
manifest for a multipart object. An incomplete object is a cache miss and a later committed business
write can fill it in again. Objects from the draft random-name layout are not
migrated.

#### Read budgets and failure isolation

Only a definitive ordinary miss is a cold candidate. If KVCS is disabled or
not attempted, ordinary results do not change. After a cold attempt, GET and
GetSize return `OBJECT_NOT_FOUND` (-704) for a reported miss; Exists returns
false (0). Other errors are returned per key by the integer-returning APIs,
including Dummy batch Exists. The buffer-returning convenience APIs still use
an empty result for failure. A cold deadline or explicit SDK timeout returns
`OPERATION_TIMEOUT` (-1602); a circuit or stalled-read rejection returns
`UNAVAILABLE_IN_CURRENT_MODE` (-1011). Staging budget exhaustion returns
`BUFFER_OVERFLOW` (-10), a too-small or invalid Host destination returns
`INVALID_PARAMS` (-600), and failure to allocate the final read handle returns
`NO_AVAILABLE_HANDLE` (-200). SDK 1.0.2 Query `unavailable` returns `RPC_FAIL`
(-900) because Query does not expose the underlying error code. Callers that
previously treated every cold failure as a miss must handle negative errors;
no RPC message format changes. The cold budget covers queue wait, Query, and
GET, rather than recurring per batch or part. SDK completion can occur later, but SDK workers
own their buffers and do not write into a caller destination. Only a complete,
in-budget result is copied back by the caller. Up to eight callers with the
same cold operation and ordered list of valid keys can share a queued or active
job and its remaining deadline. The Peer does not retain completed results for
later requests. New cold reads are rejected while the active read is past its
deadline but has not finished. Queue-only read timeouts and these rejections
do not count against any circuit. Query, manifest GET, payload GET and PUT
track failure and recovery separately. Exists and GetSize can still read a
manifest while the payload circuit is open; neither can reset that circuit.
Only a complete, in-budget foreground payload read can prove recovery. An
expired in-flight operation cannot change circuit state when it completes later.
The Peer bounds owned read and write payloads separately at 128 MiB each,
including late operations and read results held by callers. The write worker
groups up to 32 logical objects or
64 MiB per batch. A write batch is reported as timed out after 30 seconds even
if the SDK has not returned. New cold writes are dropped until that batch drains;
its buffers remain owned by the worker, and ordinary writes still proceed.
After sustained failures, the affected operation allows one recovery attempt
after its cooldown, subject to the same worker and buffer limits.

Stopping the Real Peer wakes waiting cold reads and stops local staging
without waiting for a stuck SDK call. The in-flight SDK domain owns the client,
library, and buffers until completion; a permanently hung SDK call is not
cancellable and can require a process restart to reclaim its resources. SDK
1.0.2 can report some backend failures as missing, so per-key miss counters
reflect the SDK's reported result. When supplied, SDK error codes are logged
with the operation to help distinguish timeout, connection, and backend errors.
The Peer never deletes cold objects on Query failure or a miss.

KVCS metrics follow `enable_client_metric_collection` (on by default). Turning
it off skips cold peer and SDK measurements without changing budgets, deadlines
or circuit behavior. Use the Real Peer's `/metrics` endpoint to track cold write coverage and drop
reasons, queue depth, and outstanding bytes. Read outcome counters distinguish
data GET from metadata lookup. `p2p_kvcs_cold_read_joined_total` counts callers
that share a queued or active cold job; timeouts are counted once per job.
`p2p_kvcs_cold_read_rejected_by_reason_total` distinguishes full queues,
oversized key lists, and an expired active read (`active_read_timeout`), all
counted once per rejected job, from a full staging buffer, counted once per
rejected allocation. `p2p_kvcs_cold_read_copy_memcpy_ns` measures the time
spent copying all slices of a successful cold read, excluding SDK I/O and Host
range validation.
I/O counters report physical items, completed payload bytes, errors, and
elapsed time at the driver boundary, not individual native SDK batch latencies.

Two additional histograms distinguish the sources of cold read delay:

- `p2p_kvcs_cold_peer_phase_duration_seconds{op,phase}` uses `op=get`,
  `exists`, or `size`. `read_total` is one sample per nonempty Peer call and
  excludes final Host copy-back. `read_queue_wait` and `read_queue_timeout`
  record one sample when a job is dequeued or removed on timeout, split by
  whether it left the queue before its deadline. Callers joining a job do not
  add queue samples; jobs discarded on shutdown do not add samples either.
  `read_timeout_drain` measures time from the deadline until an executing
  read releases the worker. `inline_alloc_lock_wait` measures the wait to
  take the staging allocation lock in each eligible single-part GET callback.
- `p2p_kvcs_cold_driver_phase_duration_seconds{op,phase}` uses `op=query`,
  `get`, or `put`. `slot_reuse_wait` times collection of an occupied caller
  slot before issuing another batch, not the final join. `slot_wait` measures
  executor admission, including failed waits; `fifo_wait` measures enqueue
  to worker dequeue. `sdk_call` measures each native C call, including any
  callback, and does not isolate SDK-internal queues or backend service time.

The histograms have different sample units (call, job, callback, or batch).
Nested phases can overlap; do not add their percentiles.
