# Architecture

This document describes the runtime architecture implemented in `mooncake-store-rs`.

## Design Goals

- Keep the public store programming model close to Mooncake
- Reuse Mooncake TE/TENT for the data path
- Avoid a dedicated master on the route hot path
- Keep leases, segments, policies and handoff in control-plane metadata. Store object routes through a separate route interface.
- Make lifecycle changes, reclaim, and routing explicit in the client

## Hot-Path Invariant

Steady-state request hot paths must not depend on backend round trips.

- Redis, etcd, admin RPC, and other backend-owned control surfaces must stay off normal per-request read and write latency paths
- hot paths may use local snapshots, maintained caches, authority indirection, or exact maintained indexes instead
- `MetadataOnly` remains a bring-up and debugging mode rather than the normal performance target
- if a feature proposal would reintroduce direct backend reads or writes on every request, the design is wrong until the hot-path dependency is removed

## Component Model

| Component | Responsibility | Hot Path |
|-----------|----------------|----------|
| `StoreClient` | User-facing API, local state, batching, reclaim scheduling | Yes |
| `RouteOperations` / `RouteDirectory` | Route lookup, authority selection and request scheduling | Yes |
| `RemoteAccess` | Remote allocation, read pins, cold reads, acknowledgements, reporting and migration transport | Yes |
| `ControlPlaneClient` | Shared peer connections and RPC transport | Yes |
| `StorageOwnerState` | Local replica tracking, CLOCK eviction, route-aware reclaim | Yes on storage nodes |
| `MetadataBackend` | Leases, segments, policies, quotas, devices and handoff | No for default `EmbeddedWrh` route lookups |
| `RouteStore` | Conditional writes, object lookups and backing indexes | Yes for `MetadataOnly` |
| `TentEngine` / `TentTransportFactory` | Data transfer and remote segment access | Yes |
| `LocalAllocatorState` | Local segment reservation and release | Yes for local storage |

```mermaid
graph LR
    A["Store API"] --> B["StoreClient"]
    B --> C["RouteOperations / RouteDirectory"]
    B --> D["Allocator"]
    B --> A2["client / RemoteAccess"]
    A2 -->|Shared connection pool| E["peer-rpc / ControlPlaneClient"]
    B --> R1["route / reporting"]
    R1 -->|Owner batches| A2
    A1["Admin HTTP / CLI"] -->|Submit or query| M1["Store migration coordinator"]
    B --> M1
    M1 -->|Remote attempt| A2
    M1 -->|Verify result| C
    B --> J["StorageOwnerState"]
    B --> F["TentEngine / Transport"]
    B --> P["route / policy and placement"]
    B --> Q["route / TenantQuota"]
    P -->|Policy lookup| G["MetadataBackend"]
    Q -->|Reservations and accounting| G
    B --> L["lifecycle / NodeRegistry"]
    B --> L1["lifecycle / NodeReachability"]
    L1 -->|PeerConnector| E
    L -->|Leases, segments and handoff| G
    J --> T["cold_tier / device management"]
    T -->|Device records and usage| G
    T -->|Owner leases| L
    T -->|Remote storage| A2
    C -->|MetadataOnly| K["RouteStore"]
    C -->|EmbeddedWrh| M["WRH mesh and route authorities"]
    M -->|RouteControlTransport| E
    C -.->|Cold tier recovery| R["RouteRecoveryIndex - pending removal"]
    T -.->|Managed NoF| R
    R -.-> K
    J --> C
    J --> D
    E --> H["Peer client control plane"]
    H -->|Owner operations| J
    F --> I["Peer client segment"]

    style B fill:#e3f2fd
    style C fill:#e8f5e9
    style D fill:#fff3e0
    style E fill:#ede7f6
    style J fill:#fce4ec
    style G fill:#f3e5f5
```

## Node and device management

`StoreClientBuilder` selects the tenant and injects the providers. The running
`StoreClient` keeps the namespace, tenant binding and service handles. It
has no direct access to `MetadataBackend`. Migration and hot-upgrade helpers
use a factory that creates a builder with the same scoped providers.

- `lifecycle::NodeRegistry` allocates and renews leases, queries live members,
  checks segment ownership, publishes and withdraws segment announcements,
  and records handoffs. A standby accepts the matching successor epoch up to
  and including the handoff deadline.
- `cold_tier` registers device records, refreshes the device snapshot, selects
  devices and accounts for usage. Managed NoF supplies the labels it owns.
  Lifecycle serializes updates to those labels with heartbeat publication so
  a delayed heartbeat cannot restore withdrawn ownership.
- The membership worker schedules node, quota and device refreshes. Each
  service owns its backend operations. The worker holds a weak reference to
  the storage owner for optional device refreshes.

The allocator manages local ranges. The transfer engine publishes transport
descriptors. The node registry publishes the corresponding segment records
in the cluster metadata store.

## Migration ownership

The coordinating Store runtime owns the task ID, execution attempts, backoff
and terminal status. It dispatches to its local worker or to the designated
peer, then checks the object route if an attempt or status query fails. The
Admin service resolves the coordinator and forwards operator requests. It
holds no migration queue. Restarting Admin leaves accepted tasks running.

Lifecycle prepares evacuation by publishing the draining state and checking
a hot-upgrade successor when required. The client executes the drain using
the existing migration and reclamation paths. These flows work without an
Admin process. See the [route migration guide](../../../deployment/store-rs/route-migration.md).

## Tenant policy, placement and quota

Both route modes use the same policy, placement and quota modules in
`mooncake-store-route`. The client coordinates a request across those modules,
the allocator, transport and route directory.

- **Policy.** At startup the policy resolver merges tenant, domain and object-set
  settings in that order. More specific values override inherited settings.
  The route module also initializes and validates the routing mode and fanout.
  The client applies the resolved fairness and bandwidth limits to transfers.
- **Placement.** The client supplies the membership snapshot. Placement filters
  eligible owners and ranks them per object. The client reserves physical space
  on the selected owners and handles allocation failures.
- **Quota.** `TenantQuota` calculates logical byte and object deltas, reserves
  quota, and settles or aborts reservations. When a tenant exceeds its limit,
  it selects same-tenant candidates within a bounded retry budget. The client
  performs each removal through the normal deletion path. The quota module
  then refreshes the accounting version before retrying.

Choosing a storage owner determines where object bytes can reside. Choosing
an embedded authority determines which node maintains the route record.
These decisions use different candidate sets.

## Route Control

### Default mode: `EmbeddedWrh`

In the default route mode, the route directory chooses authorities with embedded weighted rendezvous hashing.

- candidates come from live client leases
- only compatible, route-capable clients are considered
- the top `route_topk` authorities are selected per key
- the highest-ranked authority is the CAS primary
- the remaining `route_topk - 1` authorities are mirrored authorities
- route reads and route CAS go to authorities through the client-owned control-plane transport
- if the mirrored set does not resolve a key, lower-ranked authorities in the same WRH ordering can still be queried

This keeps object route lookups on the authority mesh and off the metadata hot path in normal `EmbeddedWrh` deployments.

`mooncake-store-route` schedules control-plane operations. It defines the
route control request/response envelope, dispatches inbound route-authority
requests to the local authority service, and turns outbound transport replies
back into route lookup/CAS/list results. `mooncake-store-peer-rpc` owns the
Tonic transport, streams, timeouts and protobuf codecs. The client binds its
allocator, eviction and migration implementations to the peer service traits.
Client maintenance flows that already know the affected object key, including
drain, migration, and shrink, update object routes through the same
`RouteOperations` CRUD/CAS facade as put, get, delete, and exist paths. They do
not write directly to selected route authorities.

Route operations use the following components:

- `shim`: public object route operation and integration shim, including `RouteOperations`, `build_metadata_route_directory`, hit reporting, and authority/membership contracts
- `mooncake-store-authority` owns the CAS protocol, versioned route table, delete markers and reverse indexes.
- `mesh` ranks authorities, groups requests by destination, schedules primary, mirror and repair calls, retries transport errors and manages local table registrations.

### EmbeddedWrh updates and convergence

In `EmbeddedWrh`, `mooncake-store-authority` defines the protocol for updates and exchanges
between authorities. A `RouteCasRequest` carries the key, the expected version
and the proposed route or deletion. Each item has its own `CasResult`.
A conflict returns `applied = false` with the observed state. A backend failure
returns `Err`.

- **Publish and update.** An absent expectation requires an absent live route.
  An explicit version must match the live route or, when the live route is
  absent, a retained delete marker. A marker rejects proposals at or below its
  version. Authority code computes the next version and determines whether a
  conflict permits a retry. A create can advance past a retained delete version.
  A live object blocks a competing create. For single and batched puts,
  `RouteOperations` schedules at most one retry and returns the final outcome
  and the version it submitted for each object.
- **Lost or incomplete CAS reply.** The route layer requests one bounded read
  from the same authority through peer RPC. It never replays the write to
  confirm it. The authority checks the proposed route, expected version and
  delete marker against the returned record. A read cannot prove a deletion
  or tombstone publication. If the read fails or returns the wrong number of
  records, the whole batch remains uncertain. With a complete read, each item
  is checked independently. The client retains reservations and quota for
  any item whose outcome remains unknown.
- **Delete.** A fenced delete first publishes a tombstone at the successor
  version. Compaction targets that exact version so it cannot remove a later
  publish. The client determines when a cold or managed NoF object
  needs a pending delete before physical cleanup.
- **Mirror.** Only committed updates generate mirrors. The serving authority
  is excluded. Deletions carry the committed delete version and may reach
  retained members outside the normal mirror set.
- **Read and repair.** The highest observed version wins. A delete marker wins a tie.
  At equal versions, a deleting route takes precedence over an active route.
  Between different active routes at the same version, the
  protocol prefers a readable copy and then compares canonical route keys.
  Repairs target missing, stale or divergent observations. An unanswered
  request provides no evidence of absence.

`MetadataBackend` in `mooncake-store-core` handles control-plane state.
The independent `RouteStore` trait in the same crate provides conditional writes, object reads,
batch lookups, scope and reuse queries, and cold and NoF backing indexes.
The client binds the two handles to the same tenant through `for_tenant` and
`for_route_tenant`. A store already bound to a different tenant is rejected
before the client registers its lease.

In `EmbeddedWrh`, the mesh resolves live object routes. The authority protocol
has no dependency on `RouteStore`.

> **Design deviation — pending removal.** Cold storage and managed NoF still
> use `RouteRecoveryIndex` to access auxiliary records in `RouteStore`. This
> temporary path is isolated in `mooncake-store-route/src/recovery_index.rs`.
> The direct `MetadataOnly` path remains independent.

On a mesh miss during startup, the recovery index can supply a hint. It clears
stale memory replicas and advances the version on a copy. The client combines
that copy with the local manifest and publishes through the route directory.
Managed NoF also uses the index to find objects by target, refresh records and
remove stale entries with a version check.

The embedded directory selects the authority for an update. The primary checks
the version and updates its table under the registry's write guard.

The mesh registry creates a `Box<dyn RouteTable>` for each namespace and authority
pair with `<dyn RouteTable>::new(delete_marker_budget_bytes)`. The in-memory table
and its indexes stay private. `RouteMetricsSink` receives routing events.

`RouteAuthorityService` in `mooncake-store-route` handles requests addressed to a
namespace and authority. The route crate re-exports four query types from
`mooncake-store-authority`. Use `RouteAuthorityRecord` for a route and its delete
version, `RouteAuthorityPresence` for versions alone, `RouteOwnerPage` for a page
of routes and `RouteGaugeSnapshot` for aggregate counts.

Each route authority maintains an exact `replica owner -> ordered object key` index. Owner maintenance
queries use cursor pagination with a fixed 256-route default and maximum page size; compatibility
maintenance visitors consume these bounded pages until the response omits `next_cursor`.

Owner maintenance consumes pages through a visitor and retains only the current authority pages.
The compatibility `Vec` API has a fixed 256-route total limit and returns an explicit error when a
continuation exists. Custom authority services keep source compatibility and fail closed until they
implement the paginated service method. `MetadataOnly` applies the same fixed compatibility limit.

Route authority policy is bootstrap-validated through metadata:

- every client starts with a local `route_control` (cluster-level, fixed at startup) and `route_topk` (fallback, overridable via tenant policy)
- the first client in a metadata keyspace writes the default cluster route policy with create-if-absent semantics
- runtimes then resolve the effective route policy from the stored metadata key for their default tenant, otherwise the default cluster policy
- later clients must match that effective policy or startup fails

This keeps route-authority fanout deterministic across the cluster instead of letting each client silently pick a different authority set size.

### Centralized routing with `MetadataOnly`

The metadata directory reads the injected `RouteStore` directly. Each item in
a batch uses its own `RouteStore::compare_exchange`. An absent expectation
requires an absent key. A supplied version must equal the live version.
A mismatch returns the current record with `applied = false`. Storage failures
return an error. Redis checks the version and updates indexes in one Lua script.
Etcd uses a revision-guarded transaction. The in-memory backend holds a route
write lock across the check and mutation.

Ordinary removal is one conditional delete. A subsequent create can start at
version 1. The store keeps no delete marker or version floor. Cold storage may
still require a pending delete while physical cleanup runs. Recovery reads the
same store once and propagates storage errors. The client registers no local
authority and rejects distributed route RPCs in this mode.

| Route Mode | Route Read Path | Route Write Path | Best For |
|------------|-----------------|------------------|----------|
| `EmbeddedWrh` | Authority RPC across ranked WRH authorities | Authority CAS with mirrored top-k publication | Normal deployments |
| `MetadataOnly` | Route store | `RouteStore::compare_exchange` | Simpler debugging and bring-up |

## Membership Snapshot Model

`StoreClientBuilder::build(...)` publishes the client lease, prewarms a live-client snapshot, and then starts a background membership sync worker.

The shared snapshot is the membership truth used by the hot request path.

- route-authority selection reads the cached snapshot
- routed placement reads the same cached snapshot
- runtime lease lookup and preferred-storage resolution read the same cached snapshot
- successful background refresh replaces the whole snapshot
- failed refresh keeps the last successful snapshot available

This keeps `list_live_clients()` off the normal request path. Metadata still owns the durable lease set, but request-path consumers read a locally cached view that is refreshed asynchronously.

The membership worker also schedules refreshes for the route module's
`QuotaPolicyCache`. Clients in one route namespace share this cache. Policy
lookups release its lock before calling the metadata backend.

- tenant quota policy is cached per tenant root instead of being re-read from metadata for every object write
- the default tenant's root quota policy or cached absence is seeded during client build, so the first steady-state request does not need a backend lookup just to learn that default-tenant policy state
- the cache shares the same worker thread and timer as membership refresh
- the worker prunes idle tenant-policy entries and opportunistically refreshes recently used stale entries
- hot writes still refresh a missing or stale tenant policy on demand when needed

This keeps membership and tenant-policy maintenance on one metadata-cache loop without turning tenant policy into a global full-scan snapshot.

The membership snapshot is runtime cache, not protocol configuration:

- membership snapshots are refreshed in the background
- route policy is durable cluster configuration stored in metadata
- request-level tenants affect scoped object keys, not the cluster-wide route-authority policy

## Write Path

A write is split into route resolution, allocation, transfer, and route publication.
For a public put, route publication uses create-only CAS. If concurrent writers
try to create the same scoped key, the winner publishes its payload. A loser
releases its reservation and reports a conflict. After deletion, a later create
can publish a new version of the same key.

For routed batch writes, remote replica transfers are coalesced by tenant and scratch-window
capacity before route publication. Large same-tenant batches therefore pay one transfer-completion
wait per chunk instead of one wait per object.

If a routed write fails during remote transfer before the object route is published, the client
releases the prepared allocations, quarantines the failed remote storage runtime, refreshes its
membership snapshot, and retries placement when the request is not pinned to a hard required
segment. This keeps transient storage-owner transport failures from escaping into Python backup
threads as fatal exceptions.

For routed batch writes, retry placement re-ranks candidates after each membership refresh instead
of reusing only the pre-failure ranking. When a rollout removes one runtime and introduces a
successor between attempts, the retried batch can move onto the newly visible live runtime instead
of exhausting only the stale pre-refresh owner list. The reserve stage now uses the same retry
envelope: transient `no placement candidates` / `not enough writable owners` windows back off
briefly, refresh membership again, and wait for a standby successor to become active before the
batch gives up.

Delete follows a rollout-era convergence rule now. If a route delete CAS loses to a fresher
still-active route version during cleanup or handoff, the client only retries when metadata can
prove that the fresher route is a targeted hot-upgrade or standby-promotion successor for the same
replica lineage. Ordinary delete-versus-rewrite races, including same-payload rewrites, still
surface a conflict instead of deleting the fresher rewrite.

Segment-announcement metadata faults such as missing or non-contiguous published storage target
chunks are treated as stale segment state first. The client invalidates cached segment state and
may retry the write, but it does not quarantine the touched storage runtimes on that signal alone.
Remote transfer planning splits each request at both local registration limits and the storage
target chunks published in the target segment announcement. The route still records one logical
replica, but the transport only receives slices that fit inside one registered storage target
chunk, matching classic RDMA transfer-engine requirements when a segment is backed by multiple
contiguous registrations.

Classic TE P2P deployments also publish the TE segment descriptor in the Store-RS segment
announcement. The logical `segment_name` remains the allocator and route identity, while
`transport_endpoint` names the peer RPC endpoint and `transport_segment_descriptor` carries the
full TE RAM descriptor that Redis-backed TE metadata would otherwise store under
`mooncake/ram/[segment_name]`. Before `openSegment`, Store-RS preloads that descriptor into the
local TE cache so P2P opens have the same device/GID/buffer view as Redis metadata opens without
adding a backend lookup to the request path.

Replica routes keep two separate coordinates. `ReplicaRoute::offset` is the actual transport
target address used by TE/TENT and is the byte location of the stored payload in the segment
storage target map. `segment_offset` belongs to the local allocator and reclaim path. Segment
announcements publish the exact `logical_offset -> target_offset` storage chunks derived during
local registration; writers use those chunks as the only allocator-to-transport mapping source.
Scratch buffers are registered for staging only and are never published as object-addressable
storage. Local direct reads, batch reads, and drain migration translate `offset` through the
selected segment's storage target map before copying from local storage, so local and remote reads
observe the same bytes even when the transport target coordinate is not the process virtual address.

```mermaid
sequenceDiagram
    participant App
    participant Client as StoreClient
    participant Route as RouteOperations
    participant Alloc as Allocator/ControlPlane
    participant Evict as Storage Owner State
    participant Peer as Remote Storage Client
    participant TE as TE/TENT

    App->>Client: put / batch_put
    Client->>Client: resolve replication policy
    Client->>Alloc: reserve local or remote segment space
    Alloc-->>Client: reservations
    Client->>TE: write buffers into chosen segments
    TE-->>Peer: transfer payload
    Client->>Route: publish ObjectRoute
    Route-->>Client: route version / CAS result
    Client->>Evict: track local replicas
    Client->>Peer: batch track remote replica routes (best effort)
```

### Placement rules

The current implementation supports:

- local-only writes
- routed writes to remote storage nodes
- local-first placement with remote spillover
- explicit preferred segment hints
- explicit preferred storage owner hints
- multi-replica placement

The default request policy prefers local storage when available. When local capacity is insufficient, the client allocates on remote storage nodes selected by the planner and the replication policy.

### Remote storage-owner tracking

Route publication and eviction are intentionally decoupled across two owners:

- the route owner is responsible for the authoritative object route version
- the storage owner is responsible for the actual bytes and local capacity

After a write publishes a route, the writer groups replicas by remote storage owner and sends the published routes through `BatchTrackReplicaRoutes`.

This lets each storage owner update its local eviction clock from the published route directly, instead of rebuilding state from metadata during normal write traffic.
Newly published replicas enter the storage-owner clock with one write-fresh grace pass. Real read
and route-query hits still use the read-hot path, so hot data outlives merely fresh writes without
coupling boolean existence probes to eviction accounting.

## Read Path

For reads, the client first resolves the object route, then groups reads by remote segment and submits transfer requests through TE/TENT.
When the selected replica is local, the client still resolves the same `ReplicaRoute::offset` target coordinate that remote TE reads use, then maps that coordinate back to the local storage registration.
Successful route lookup APIs are also access signals: `query_route` and `get_size` report active
route hits to the storage owners best-effort, using the same local/CLOCK and control-plane
hit-report path as completed reads. Existence checks stay boolean probes and do not report hits.

```mermaid
sequenceDiagram
    participant App
    participant Client as StoreClient
    participant Route as RouteOperations
    participant Evict as Storage Owner State
    participant TE as TE/TENT
    participant Peer as Remote Storage Client

    App->>Client: get / batch_get
    Client->>Route: lookup route
    Route-->>Client: ObjectRoute
    Client->>Evict: report active route hit
    Client->>TE: open segment and submit read batch
    TE-->>Peer: fetch bytes
    TE-->>Client: completion status
    Client->>Evict: mark local hits
    Client->>Peer: batch report remote hits (best effort)
    Client-->>App: value or copied buffer
```

The read path supports:

- single get and batch get
- direct copy into caller buffers
- multi-buffer reads for fragmented targets
- registered-buffer reads for reduced copy overhead

### Read-hit reporting

Successful reads update eviction heat at the storage owner:

- local hits are reported directly into the local `StorageOwnerState`
- remote hits are grouped by replica owner and sent through `BatchReportRouteHits`

Hit reporting is best-effort. It improves eviction quality but is not part of correctness.

## Allocation and Reclaim

Allocation is split by storage ownership.

- local allocations use `LocalAllocatorState`
- remote allocations use control-plane RPC to the owning client
- remote allocator capacity errors remain owner-local results; transport or protocol failures quarantine that owner and let placement move on

Local storage and scratch memory support three allocation modes:

- transport-managed memory through the TE/TENT transport
- native HugeTLB mappings allocated from the host's reserved pool
- ordinary native mappings with `MADV_HUGEPAGE` advice

The Python host allocator uses shared `memfd` mappings. HugeTLB uses a
hugetlb-backed fd. THP uses an ordinary fd and passes the advice request to
the dummy server so it can align and advise its own mapping of the same fd.

Reclaim is explicit and route-aware.

- internal route replacements schedule release for the old replicas
- deletes schedule reclaim after route removal
- `reclaim_grace_ms` controls scheduled delayed release behavior
- remote release uses batched allocator RPC
- queued reclaim cleanup is idempotent for duplicate local or remote release, but direct non-cleanup release still surfaces allocator errors

### Storage-owner CLOCK with route-owner CAS

Capacity pressure is resolved by the storage owner, but correctness is still enforced by the route owner.

```mermaid
sequenceDiagram
    participant Client as StoreClient
    participant Alloc as LocalAllocatorState
    participant Evict as StorageOwnerState
    participant Route as RouteOperations

    Client->>Alloc: reserve local space
    Alloc-->>Client: Allocator error
    Client->>Evict: evict_one(preferred_segment?)
    Evict->>Evict: stale/orphan pre-pass over tracked local replicas
    Evict->>Evict: pick CLOCK victim
    Evict->>Route: CAS route without victim replica
    Route-->>Evict: applied / current route
    Evict->>Alloc: release victim bytes after CAS success
    Evict-->>Client: reclaimed or exhausted
    Client->>Alloc: retry reservation
```

The important invariants are:

- a stale/orphan pre-pass runs before live CLOCK eviction and can reclaim tracked local allocations whose authoritative route already moved away from this runtime
- each stale/orphan pre-pass checks only a bounded cursor slice of tracked keys; eligible stale/orphan allocations found in that slice are reclaimed before live CLOCK victims, while later cursor slices are left for subsequent attempts
- tight eviction retry loops are rate-limited so one allocator miss cannot turn into repeated full route sweeps
- pending local reservations are still protected until publish or timeout, even during eviction pressure
- `reclaim_grace_ms` delays scheduled cleanup, but storage-owner eviction pressure can reclaim stale/orphan local allocations earlier once the authoritative route no longer references them
- a local replica is never released before the authoritative active route no longer references that local allocation
- a route-missing lookup is treated as inconclusive for allocator release; reclaiming confirmed-deleted ghost allocations requires a separate confirmed-absent proof path
- a failed CAS refreshes local eviction state instead of guessing
- a storage owner can rebuild its CLOCK from route state if best-effort tracking falls behind
- local CLOCK eviction is enabled only on clients labeled `storage=true`
- routed writers without local storage keep the spill-remote behavior

Remote allocator RPC follows the same pattern on the storage owner side. A live remote storage owner returns a real allocator error when it still cannot free capacity. The caller does not silently downgrade that case to metadata allocation.

### Background watermarks plus synchronous fallback

The local storage owner now has two reclaim modes:

- background mode: poll local allocator usage and reclaim from the high watermark down to the low watermark
- synchronous mode: when a reserve still fails, evict immediately and retry the allocation

This keeps steady-state pressure off the front path while still preserving a deterministic fallback under bursty writes.

Default local-memory thresholds are:

- high watermark: `90%`
- low watermark: `80%`
- poll interval: `100ms`

Startup also normalizes the storage role:

- `storage=true` is rejected when `storage_bytes=0`
- `storage_bytes=0` without an explicit storage label is normalized to `storage=false`

## Control Plane

`StoreClientBuilder` creates one peer transport per runtime. The route directory,
reachability probe and remote storage adapters share it. The runtime owns the
listener. Borrowed restore workers share outbound connections and cannot stop
the listener or clear the channel pool.

- `lifecycle::NodeReachability` decides how to handle a connection failure
  during takeover and reads. Its `PeerConnector` attempts the connection.
  An invalid endpoint returns an error without marking the peer unreachable.
- `client::remote::allocator` groups remote reservations by owner and by
  segment constraint. It uses the owner's publication capability and keeps
  original request indices for partial results and rollback.
- `client::remote::cold` batches initial reads and backpressure retries by
  owner, converts replies and sends completion acknowledgements. TE/TENT
  carries the payload. The allocator's `ReadPinRegistry` counts readers of
  staging slots. `PinForRead` confirms existing pins without incrementing
  the count. The final acknowledgement allows the owner to release the slot.
- `route::reporting` groups hits and replica updates, deduplicates keys and
  schedules asynchronous owner reports through `RouteReportTransport`.
  Storage owners update their own replica trackers and CLOCK state.
- `client::migration` submits and monitors migration attempts, including
  owner-side cold restore. Remote attempts use the shared transport.

For route control, that batch substrate serves both the CAS primary and the mirrored remainder of the `route_topk` authority set.

## Metadata Model

Metadata backends store four persistent categories of data:

- client leases
- segment announcements and segment lifecycle state
- object routes, when metadata persistence is needed
- tenant policy and strict-quota metadata

For membership specifically, metadata is the authoritative lease store, while the client runtime keeps a prewarmed and background-refreshed snapshot for request-path reads.

Client-lease registration uses `allocate_client_lease`: the metadata backend atomically derives the next epoch from `max(active epochs for stable_id, persistent HWM) + 1`, writes the lease under that epoch, and returns the assigned `ClientRuntimeId`. Republishing the same `(stable_id, epoch)` through `upsert_client_lease` is a refresh and extends the lease TTL in place — heartbeat and lifecycle-state updates use that path. The backends implement the allocation differently: the in-memory backend holds the active-epoch set and HWM under its write lock, Redis uses a dedicated Lua script over a `by-stable` set and an HWM key, and etcd uses a txn loop over per-epoch marker keys and the HWM key. Callers never supply an epoch; the `ClientEpoch` type remains internal to serialization, handoff plans, and metadata keys.

The metadata backend stores committed and pending tenant usage, per-object
accounting and reservation records. In memory, each transition runs under a
write lock. Redis uses Lua scripts and etcd uses conditional transactions.

For a put, the client requests quota before allocation and data transfer.
After route publication succeeds, the client asks `TenantQuota` to finalize
the reservation. A remove applies a negative delta at logical deletion, even
when physical reclamation runs later. A failed write can abort its reservation.

A routed batch reserves quota in scoped-key order. If admission fails, the
client aborts reservations it acquired for earlier items. Each successfully
published item finalizes its own reservation.

### Backend support

| Backend | Use Case |
|---------|----------|
| Redis | local development, e2e, route and segment persistence |
| etcd | store metadata for distributed deployments |
| in-memory | unit tests |

## Lifecycle and Elasticity

`StoreClient` also exposes lifecycle operations that are used by the compatibility facade.

| Capability | Description |
|------------|-------------|
| `activate` / `enter_standby` / `enter_draining` | Drive client lifecycle state |
| `plan_handoff` | Prepare successor handoff metadata |
| `expand_local_memory` | Add new local storage capacity |
| `drain_segment` / `retire_segment` | Drain and retire individual local segments |
| `evacuate_owned_replicas` / `evacuate_owned_replicas_via` | Rewrite live routes away from a draining client and retire emptied segments |
| remove + reclaim | Delete route state and release segment space |

These APIs are what the e2e suite uses to validate dynamic membership, elastic expansion, true client shrink, and hot-upgrade handoff.

During full client shrink, route changes for known keys are published through
the same object route CRUD/CAS facade as normal client operations. The client
does not perform a separate route-authority mirror pass before shutdown.

## Observability

The client contains a built-in typed metrics registry and a lightweight HTTP exporter.

Observability is split into three stages:

- request-path code records facts into typed families close to the state transition
- `snapshot_metrics()` builds one immutable view of registry + process facts
- the exporter renders Prometheus text from that snapshot without mutating state

This avoids continuing to grow one branchy `operation -> counters` map and keeps `/metrics` deterministic under concurrent request traffic.

### Metrics

Metrics are recorded per operation and status.

Examples include:

- route lookups
- local copy and remote transfer work
- control-plane batch operations
- bytes in and bytes out
- accumulated latency and max latency
- metadata backend operation latency, inflight calls, and typed outcomes for Redis, etcd, or another `MetadataBackend`
- tenant quota reservation / finalize / abort / reconcile outcomes
- route-authority publish latency and storage-owner read/write traffic observed from control-plane route CAS, route-hit, and replica-track handlers

The same tracker framework also covers eviction-related work such as:

- storage-owner eviction attempts
- route-hit reporting RPC
- replica-route tracking RPC
- strict tenant quota protocol transitions

### Tracing

Log-oriented tracing is built on `tracing` + `tracing-subscriber` and can be enabled from code or by environment variables.

Jaeger profiling uses the same operation boundaries as the metrics registry:

- `OperationTracker` creates semantic profiling spans for request APIs and internal stages when profiling is enabled; spans can go to OTLP/Jaeger, a local JSONL file, or both
- request API spans such as `store.put`, `store.batch_put_from`, `store.get`, and `store.batch_get_into` become the root of the in-process waterfall
- local JSONL profiling can also emit `store.api_items.v1` records for `batch_put_from` and `batch_get_into` when `MC_STORE_RS_TRACE_ITEM_METADATA=1`; these records keep per-item key hash/prefix, namespace, runtime id, SGLang TP rank, KV kind, byte count, and status in the offline artifact instead of high-cardinality metrics labels
- control-plane stages use names such as `control.route_lookup`, `control.allocate`, `control.route_publish`, and `control.replica_track`
- data-plane stages use names such as `data.transfer_write`, `data.transfer_read`, `data.local_write`, and `data.local_read`
- the metadata backend wrapper creates child spans for Redis, etcd, or another `MetadataBackend`
- spans carry `mooncake.phase`, `mooncake.flow`, `mooncake.request_id`, `mooncake.item_count`, byte counts, and target-count attributes so Jaeger traces can be correlated with metrics time series
- disabled profiling is an atomic fast path and does not build spans or touch the exporter
- `/tracing` on the metrics HTTP server can turn profiling on or off dynamically after an OTLP endpoint or JSONL file is configured
- high-throughput profiling can set a sample ratio before exporter initialization to keep the collector from becoming the bottleneck

## Python Compatibility Architecture

The Python package exposes two runtime paths over the same Rust implementation.

### Real path

`MooncakeDistributedStore.setup(...)` builds a native `StoreClient`.

That means:

- route lookups use the same `RouteOperations` facade and `RouteDirectory` implementation
- allocation uses the same local / remote allocator logic
- data transfer uses the same TE/TENT transport path
- lifecycle, reclaim, tracing, and metrics share the same implementation as Rust callers

### Dummy path

`MooncakeDistributedStore.setup_dummy(...)` connects to a standalone `mooncake-store-rs-client` process.

That path is split as follows:

- gRPC carries compatibility operations such as put/get/batch RPCs
- a Unix-domain side channel passes shm file descriptors for registered buffers
- the standalone server resolves those shm registrations and forwards operations into the native store runtime

This preserves compatibility for integrations that expect a dummy client / external server split while keeping the real store logic inside the Rust runtime.

## Code Map

| Path | Role |
|------|------|
| `crates/mooncake-store-core` | Shared contracts and store model |
| `crates/mooncake-store-rs-metadata` | Redis, etcd and in-memory adapters for metadata and route storage |
| `crates/mooncake-store-lifecycle` | Node registry, lease publication, membership, segment announcements and handoff |
| `crates/mooncake-store-route` | Policy resolution, quota accounting, replica placement and both route directories |
| `crates/mooncake-store-authority` | Publication, deletion, mirror and recovery rules, route storage and versioned indexes |
| `crates/mooncake-store-client/src/client/mod.rs` | `StoreClient` assembly and module composition |
| `crates/mooncake-store-client/src/client/builder.rs` | builder defaults, lease publication, membership prewarm |
| `crates/mooncake-store-client/src/client/runtime_core.rs` | runtime lookup, placement, lifecycle, allocator helpers |
| `crates/mooncake-store-client/src/client/runtime_io.rs` | get/batch-get, route scans, migration reads |
| `crates/mooncake-store-client/src/client/runtime_write.rs` | put/batch-put and route publication |
| `crates/mooncake-store-client/src/client/runtime_alloc.rs` | local and remote allocation helpers |
| `crates/mooncake-store-client/src/client/membership_sync.rs` | background live-client snapshot refresh |
| `crates/mooncake-store-client/src/client/facade.rs` | Mooncake-compatible surface methods |
| `crates/mooncake-store-client/src/route_directory.rs` | route crate adapters for membership snapshots, local authority binding, and metrics |
| `crates/mooncake-store-peer-rpc/src/lib.rs` | control-plane module entry and exports |
| `crates/mooncake-store-peer-rpc/src/client.rs` | protobuf RPC client and stream-session reuse |
| `crates/mooncake-store-peer-rpc/src/server.rs` | protobuf RPC server and dispatch |
| `crates/mooncake-store-client/src/memory.rs` | local memory and segment tracking |
| `crates/mooncake-store-client/src/transport.rs` | transfer submission helpers |
| `crates/mooncake-store-rs-runtime/src/config.rs` | compatibility setup configuration shared by the Python runtime and CLI |
| `crates/mooncake-store-rs-runtime/src/runtime.rs` | real compatibility runtime construction |
| `crates/mooncake-store-rs-runtime/src/dispatcher.rs` | Python-compatible operation dispatch |
| `crates/mooncake-store-rs-runtime/src/dummy_client.rs` | dummy compatibility client and shm registration RPC |
| `crates/mooncake-store-rs-runtime/src/dummy_service.rs` | standalone dummy compatibility service |
| `crates/mooncake-store-rs-runtime/src/shm.rs` | shm region ownership, fd passing, shared mapping helpers |
| `crates/mooncake-store-rs-admin/src/admin/` | admin service, HTTP surface, and maintenance operations |
| `crates/mooncake-store-rs-admin/src/bin/mooncake-store-rs-admin.rs` | fixed Store-RS operator command |
| `crates/mooncake-store-rs-cli/src/bin/mooncake-store-rs-client.rs` | fixed Store-RS standalone runtime command |
| `crates/mooncake-store-rs-cli/src/bin/mooncake-store-rs-bench/` | Store-RS verification and benchmark command |
| `crates/mooncake-store-py/src/lib.rs` | private `mooncake._store_rs` Python bindings |
| top-level `mooncake-store-rs/CMakeLists.txt` | CMake-owned TE/TENT shim targets and Python component installation |
| `crates/mooncake-store-e2e` | runnable system validation |
| `crates/mooncake-store-test-utils` | test-only fixtures, counting / faulty backend decorators, `TestTransport` and `FaultyTransport` |

## When to Read Which Document

- Start with `README.md` for setup and a first run
- Read the [deployment guide](../../../deployment/store-rs/deployment.md) for scenarios and deployment roles
- Read the [Rust API](../../../api-reference/rust/store-rs.md) for Rust integration
- Read [configuration](../../../deployment/store-rs/configuration.md) for defaults and tuning knobs
- Read the [Python API](../../../api-reference/python/store-rs.md) for the Python layer
- Read [testing and validation](../../../deployment/store-rs/testing.md) for scenarios and fault-injection coverage
- Read `crates/mooncake-store-e2e/src/main.rs` for a complete runnable example
