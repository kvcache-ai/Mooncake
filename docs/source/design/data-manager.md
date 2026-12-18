# DataManager

DataManager manages the replicas held by a native Mooncake Store P2P peer.
It allocates blocks, serves local and remote I/O, and moves replicas between
local DRAM and SSD tiers. The P2P master tracks nodes, segments, and replica
locations for routing. Each peer manages the bytes for its own replicas and
uses the [Transfer Engine](transfer-engine/index.md) for network transfers.

The P2P client service uses `DataManager` for local reads and writes, lookup
and deletion, replica enumeration, and peer transfer protocols.

## Component relationships

![DataManager component relationships](data-manager-components.svg)

`ParseDataManagerOptions()` turns the tier JSON into `DataManagerOptions`.
`DataManager::Create()` initializes the local storage pools from those settings.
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

## Local and peer I/O

A local put allocates a block, writes the slices, and commits the replica.
The returned task handle tracks completion. The caller keeps the slice
buffers alive until the operation completes.

The P2P client supports two peer transfer directions:

| Direction | Remote write | Remote read |
| --- | --- | --- |
| Reverse (default) | The destination peer pulls data from buffers supplied by the requester and commits its local block. | The owner sends data to the requester's buffers. For an SSD source, the owner first copies the block into registered DRAM. |
| Forward | The requester reserves space with `PreWrite`, transfers data, and calls `WriteCommit` or `WriteRevoke`. | The requester obtains an address with `PinKey` and initiates the transfer. A lease keeps the source alive. The selected replica must be addressable by Transfer Engine. |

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
onboard_keeps_source?
    | yes (default) --> Keep slower replica
    | no            --> Remove slower replica
```

The worker can skip allocation and copying in migrate mode if the destination
has acquired a matching replica by the time the request runs.

## Transfer lifetime and shutdown

`TransferCoordinator` owns transfer batches until their backend tasks reach
terminal states. Timeouts can require draining outstanding I/O, so buffers
must remain valid while the backend can still access them. `Stop()` blocks
new operations, handles queued work, and drains active work. `Destroy()`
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

- [Configuration reference](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/conf/data_manager_configuration.md)
- [Full DRAM and SSD configuration example](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/conf/data_manager_full_example.json)
- [Allocator node capacity](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/conf/data_manager_allocator_capacity.md)
- [DataManager interface](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/include/client/data_manager.h)
- [DataManager implementation](https://github.com/kvcache-ai/Mooncake/blob/P2P-Mooncake-Store/mooncake-store-p2p/src/client/data_manager.cpp)
- [Storage components](https://github.com/kvcache-ai/Mooncake/tree/P2P-Mooncake-Store/mooncake-store-p2p/src/client/data_manager)
- [Component tests](https://github.com/kvcache-ai/Mooncake/tree/P2P-Mooncake-Store/mooncake-store-p2p/tests/data_manager)
