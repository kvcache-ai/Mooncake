# Components

This document explains the repository by module and by runtime role.

## Layer View

| Layer | Main Crates | Responsibility |
|------|-------------|----------------|
| Store model | `mooncake-store-core` | Shared types, traits, lifecycle, and route model |
| Metadata | `mooncake-store-rs-metadata` | Redis, etcd and in-memory implementations of the independent metadata and route interfaces |
| Node lifecycle | `mooncake-store-lifecycle` | Node state, lease registration, membership, segment announcements and handoff |
| Routing | `mooncake-store-route` | Tenant policy, logical quota, storage placement and route scheduling |
| Peer RPC | `mooncake-store-peer-rpc` | Node-to-node control transport |
| Route authority | `mooncake-store-authority` | EmbeddedWrh publication, deletion, conflict resolution, mirror and repair decisions, local table and indexes |
| Runtime | `mooncake-store-client` | User-facing API, storage operations and component assembly |
| KVCS binding | `mooncake-store-kvcs-sys` | Optional SDK validation, native linkage and low-level C ABI bindings |
| Python compatibility runtime | `mooncake-store-rs-runtime` | Python-facing setup, dispatcher, dummy service, and shm compatibility path |
| Admin | `mooncake-store-rs-admin` | Admin service and standalone `mooncake-store-rs-admin` command |
| CLI | `mooncake-store-rs-cli` | Standalone `mooncake-store-rs-client` and `mooncake-store-rs-bench` commands |
| Transport binding | `mooncake-store-rs-transport-sys`, `mooncake-store-rs-transport` | Native TE/TENT linkage and Rust wrappers |
| Python binding | `mooncake-store-py` | Private `mooncake._store_rs` extension and PyO3 bindings |
| Validation | `mooncake-store-e2e` | End-to-end correctness and benchmark runs |

## Core Model

### `mooncake-store-core`

Purpose:

- define the shared store vocabulary
- keep metadata, client, and bindings on one consistent type system

Main content:

- client identities and endpoint sets
- leases and lifecycle states
- routes, replicas, segments, and versions
- hugepage configuration parsing shared by Rust and Python entry points
- placement policy through `PlacementStrategy` and metadata access through `MetadataBackend`

Read this crate first if you want to understand the data model before reading the runtime.

## Metadata and route storage

`StoreClientBuilder::new_with_backends(metadata, routes, id)` accepts independent
`Arc<dyn MetadataBackend>` and `Arc<dyn RouteStore>` handles. Use
`StoreClientBuilder::new(backend, id)` when one provider implements both traits.
`StoreClientBuilder::new_embedded(metadata, id)` needs only a control-plane backend.
`MetadataOnly` routing and managed NoF require a route store. The embedded
directory and managed NoF access auxiliary records through the temporary
`RouteRecoveryIndex` adapter. The centralized directory uses `RouteStore` directly.

`mooncake-store-core` defines `RouteStore` and its two-field `RouteWriteResult`.
`RouteDirectory` uses `RouteUpdate` and `RouteUpdateResult` for both modes.
Only `EmbeddedWrh` supplies distributed delete metadata. For a standalone
centralized directory, build `mooncake-store-route` without its default
`embedded-wrh` feature. This removes the authority dependency. The full
client includes both modes and selects a directory at startup.

The client and peer RPC crates depend on `mooncake-store-route` for routing
and use `RouteUpdate` and `RouteUpdateResult` from core. The route crate
calls the authority protocol to decide when a create may retry and whether a
read-back confirms a publication. Peer RPC handles the wire format, connection
and timeout for the read.

### `mooncake-store-rs-metadata`

`build_store_backends` creates a `StoreBackends` pair for one configured keyspace.
The built-in providers share a Redis connection pool, an etcd runtime or in-memory
state across tenant views. Each `route_store.rs` module implements object reads
and `RouteStore::compare_exchange`. The metadata directory returns the observed
route and the outcome directly, without distributed publication retries.
Redis applies the version check, route mutation and secondary index changes in
one Lua script. In memory, route updates use a lock separate from lease updates.
Callers that only need control-plane data can use `build_store_metadata_backend`.

Backends:

| Backend | When It Is Used |
|---------|------------------|
| `RedisMetadataBackend` | default local runs and e2e |
| `EtcdMetadataBackend` | distributed store metadata |
| `InMemoryMetadataBackend` | tests |

Main responsibilities:

- live client lease storage
- segment announcement storage under the owning runtime; Redis stores these records in the same TTL-backed client resource hash as the lease
- segment lifecycle updates
- route policy and handoff storage
- object routes and backing indexes through `RouteStore`

## Routing and resource decisions

### `mooncake-store-route`

| Module | Responsibility |
|--------|----------------|
| `policy` | Resolve scoped tenant settings and validate the routing configuration |
| `quota` | Cache tenant limits, compute usage deltas, select eviction candidates and manage reservations |
| `placement` | Filter storage owners and rank candidates for single and batched requests |
| `directory` and `shim` | Provide route operations shared by centralized and embedded routing |
| `mesh` | Select embedded authorities and schedule remote requests, mirrors and repairs |

The first three modules work with either route mode. The client supplies
membership and executes physical allocations, transfers and removals. It also
applies fairness and shaping settings to request execution.

## Client Runtime

### `mooncake-store-client`

This is the main crate that applications use.

It contains the public builder, request API, allocator logic, route directory wiring, peer service adapters, and transport helpers.

#### Public entry points

- `StoreClient`
- `StoreClientBuilder`
- `PutRequest`, `GetRequest`
- `ReplicationPolicy`
- `PlacementPlanner`

#### Internal runtime areas

The client declares its request types, state, membership sync, adapters,
cold-tier services and ExtentStore workers as Rust modules. Each handler module can implement methods
on `StoreClient`. For example, `runtime_write` calls the publication error
handler in `runtime_alloc` directly. That method is visible within `client`
through `pub(super)`. The crate root exports the public request types and
compatibility trait.

| Area | Files | Responsibility |
|------|-------|----------------|
| Client assembly | `src/client/mod.rs`, `src/client/builder.rs` | public builder, client composition, startup defaults |
| Client runtime | `src/client/runtime_core.rs`, `src/client/runtime_io.rs`, `src/client/runtime_write.rs`, `src/client/runtime_alloc.rs`, `src/client/facade.rs` | request-path logic, lifecycle, batching, reclaim, compatibility surface |
| Node registry | `mooncake-store-lifecycle/src/registry.rs` | lease, segment and handoff operations across client and background tasks |
| Cold device management | `src/client/cold_tier/registry.rs`, `src/client/cold_tier/device.rs` | registration, cached device discovery, selection and usage updates |
| Helper clients | `src/client/builder.rs` | scoped builder creation for upgrades and migrations |
| Membership sync | `src/client/membership_sync.rs`, `src/client/state_core.rs` | prewarmed live-client snapshot and background refresh |
| Remote access | `src/client/remote/{mod,allocator,cold,reporting}.rs` | shared peer access for reservations, releases, remote reads, acknowledgements and reports |
| Reachability | `mooncake-store-lifecycle/src/reachability.rs` | peer checks during segment takeover and reads |
| Route reporting | `mooncake-store-route/src/reporting.rs` | target selection, batching and asynchronous dispatch of hits and replica updates |
| Control plane | `mooncake-store-peer-rpc/src/{lib,client,server}.rs` | peer transport, connection reuse, protobuf codecs and service dispatch |
| Route control | `src/route_directory.rs` | embedded weighted rendezvous and metadata route mode |
| Memory tracking | `src/memory.rs` | local storage segments, scratch, registered buffers |
| Placement planning | `src/placement.rs` | supply client snapshots to the route placement planner |
| Observability | `src/observability.rs` | tracing, metrics registry, HTTP export |
| Transport helpers | `src/transport.rs` | transfer submission and completion helpers |

Read pin accounting belongs to the allocator. A promoted slot stays pinned
until its final reader acknowledges completion or the staging timeout expires.
Cold storage owns the staging buffers and their timeout policy.

#### Explicit route migration runtime

- `mooncake-store-client/src/client/migration/mod.rs` owns the task queue, retry budget,
  status polling and route completion checks.
- `src/client/migration/drain.rs` advances one parent task per device, schedules
  up to 16 object moves at a time and verifies that the device has no remaining
  route references or outstanding I/O. The cold-tier module owns the device
  state transition, conditional backing removal and usage accounting.
- `src/client/migration/control.rs` connects the coordinator to the local
  executor, peer RPCs and the active route directory.
- `src/client/migration/executor.rs` runs individual attempts. The migration kernel
  in `src/client/runtime_io.rs` copies the payload, publishes the route and
  initiates reclamation.
- `mooncake-store-peer-rpc` transports task submission, lookup and listing
  separately from individual execution requests and status queries.
- `mooncake-store-rs-admin` provides operator access over HTTP and the CLI.

## Transport Layer

The top-level CMake project owns the native shim targets
`mooncake_store_rs_classic_shim` and `mooncake_store_rs_tent_shim`. CMake links
them to the existing `transfer_engine` and `tent_shared` targets, passes their
target-file paths into Cargo, and installs the shim libraries with the Python
component. The Rust sys crate owns the FFI surface and validates those explicit
paths; it does not configure or build CMake targets.

### `mooncake-store-rs-transport-sys`

Purpose:

- expose Rust FFI over the classic-TE and TENT shims built by the top-level CMake project

What it does:

- validates the explicit Mooncake source, CMake build, and shim-library paths passed by CMake
- binds Rust transport code to the CMake-owned classic-TE and TENT shim libraries
- leaves upstream TE/TENT targets and both shim implementations under CMake ownership

### `mooncake-store-rs-transport`

Purpose:

- provide a safer Rust-facing transport API over the FFI layer

Main objects:

- `TentEngine`
- `TentEngineConfig`
- `ClassicTransferEngine`
- `ClassicEngineConfig`
- `TentTransportFactory`
- transport request and status types

## Python Compatibility

### `mooncake-store-rs-runtime`

Purpose:

- provide the Rust compatibility runtime used by Python's real and dummy modes

It owns setup configuration, dispatcher and hot-cache state, shared-memory
registration, and the dummy client/service protocol. The Python bindings and
CLI use this runtime; the admin crate owns its separate operator layer.

### `mooncake-store-py`

Purpose:

- expose the Rust runtime to Python without reimplementing store logic

What it contains:

- PyO3 bindings for the Python-facing Store classes and allocator wrappers
- the private `mooncake._store_rs` extension module
- binding-specific tensor and buffer wrappers

The root Python package exposes the selected backend through `mooncake.store`;
this crate provides the Store-RS native module consumed by that facade.

## Admin and CLI

### `mooncake-store-rs-admin`

This crate owns the admin HTTP/service layer and the fixed-backend
`mooncake-store-rs-admin` operator command.

Each `AdminService` creates its RPC client on the first request that needs a
Store node. Migration and cold-tier operations share the client's Tokio runtime
and gRPC channels. If initialization fails, the next request can retry.
The migration gateway resolves the tenant and live node lease for each request.

### `mooncake-store-rs-cli`

This crate provides the fixed-backend `mooncake-store-rs-client` command and
`mooncake-store-rs-bench` benchmark command. These commands launch Store-RS
directly; `MOONCAKE_STORE_BACKEND` selects the Python facade only.

### `python/mooncake/store/rs`

Purpose:

- Store-RS implementation selected by the root `mooncake.store` facade
- load the private `_store_rs` extension installed in the root wheel

It also provides Python-friendly wrappers for batch and buffer-oriented methods.

## Validation and Examples

### `mooncake-store-e2e`

Purpose:

- prove that the runtime behaves correctly in realistic multi-client flows
- print benchmark numbers for batch put and get

The e2e binary validates:

- single and batch I/O
- replication policy handling
- routed remote writes
- duplicate-put rejection and reuse of deleted objects' allocation space
- multi-tenant behavior
- dynamic membership and elastic segment changes
- hot-upgrade handoff flows

### `mooncake-store-rs-bench`

Purpose:

- provide a standalone, production-grade benchmark and verification binary built from the Rust workspace

The bench binary provides three subcommands:

- `bench` — concurrent single-key or batch read/write throughput and latency measurement with p50/p90/p99/p999 percentiles, configurable mode, interfaces, concurrency, batch size, and duration
- `verify` — sequential correctness checks including configurable single-key or batch read/write paths, `get_into`, `is_exist`, overwrite correctness, delete/reclaim, and tenant isolation
- `soak` — long-duration stability test with per-operation fault injection (Redis jitter, metadata drop, transport delay, transport error) and optional read verification

See the [benchmark guide](../../../performance/mooncake/store-rs-benchmark.md) for full usage.

## Suggested Reading Order

1. {ref}`Build with Store-RS <build-with-store-rs>`
2. [Deployment](../../../deployment/store-rs/deployment.md)
3. [Rust API](../../../api-reference/rust/store-rs.md)
4. [Configuration](../../../deployment/store-rs/configuration.md)
5. `crates/mooncake-store-core`
6. [Features](features.md)
7. [Architecture](architecture.md)
8. [Test and validation guide](../../../deployment/store-rs/testing.md)
