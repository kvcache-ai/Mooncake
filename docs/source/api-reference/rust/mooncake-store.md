# Mooncake Store Rust API

This page documents the Rust crate `mooncake_store` (located at `mooncake-store/rust`).
It is a **safe wrapper** around the Mooncake Store C API (`store_c.h`).

For deployment and service prerequisites, also see:

- Mooncake Store deployment guide: `deployment/mooncake-store-deployment-guide`
- Error code reference: `troubleshooting/error-code`

## Build & runtime prerequisites

The Rust crate links against the C++ Mooncake build outputs.

- **Build**:
  - Build Mooncake with Store + Rust enabled via CMake: `-DWITH_STORE=ON -DWITH_STORE_RUST=ON`
  - Or build with Cargo after exporting the CMake build directory / include paths (see `mooncake-store/rust/README.md`).
- **Runtime**:
  - Dynamic linker must find Mooncake shared libraries (typically via `LD_LIBRARY_PATH` pointing at the CMake build outputs).
  - The store client requires:
    - a **metadata server** (HTTP metadata or etcd, depending on your deployment)
    - `mooncake_master`

## Quick start (copy-paste)

```rust
use mooncake_store::MooncakeStore;

fn main() -> Result<(), mooncake_store::StoreError> {
    let store = MooncakeStore::new()?;
    store.setup(
        "127.0.0.1",
        "http://127.0.0.1:8080/metadata",
        512 << 20, // global_segment_size
        128 << 20, // local_buffer_size
        "tcp",
        "",
        "127.0.0.1:50051",
    )?;

    store.put("hello", b"world", None)?;
    let value = store.get("hello")?;
    assert_eq!(value, b"world");

    store.remove("hello", false)?;
    Ok(())
}
```

## Read-only lookups with leader discovery

Use `MooncakeStore::connect_rpc_only` to reuse the C++ Store client's
leader discovery without starting a transfer engine or mounting a segment.
It returns an `RpcOnlyStore` with no write, removal or task APIs. Reuse the
handle across requests. Setup and queries are synchronous.

```rust
use mooncake_store::{MooncakeStore, StoreError};

fn lookup() -> Result<(), StoreError> {
    let store = MooncakeStore::connect_rpc_only("k8s://inference/master", "default")?;
    let keys = ["block-0", "block-1"];
    let results = store.batch_query_read_only(&keys)?;
    for (key, result) in keys.iter().zip(results) {
        println!("{key}: {:?}", result);
    }
    Ok(())
}
```

For Kubernetes, build the SDK with `-DSTORE_USE_K8S_LEASE=ON`, ship its
Lease helper and grant the client permission to read the Lease. The SDK
monitors leader changes. A direct `host:port` stays fixed. A failed query
during failover can be retried once a leader is ready.

Use `batch_query_read_only_for_tenant(&keys, tenant)` to override the
bound tenant per batch. Both methods preserve key order and per-key errors.
A hit contains replica descriptors and an optional checksum. It grants no
read lease.

## Master RPCs

Use `MasterClient` for direct metadata RPCs with either `link` or `dlopen`.
It owns a separate C++ client and returns a handle only after the Master
connection succeeds. No Store setup, transfer engine, mounted memory or
background task poller is needed.

```rust
use mooncake_store::{master::ReplicaLocation, MasterClient, StoreError};

fn lookup() -> Result<(), StoreError> {
    let master = MasterClient::connect("127.0.0.1:50051", "default")?;
    let keys = ["block-0", "block-1"];
    let results = master.batch_get_replica_list_read_only(&keys)?;
    for (key, result) in keys.iter().zip(results) {
        match result {
            Ok(response) => {
                for replica in response.replicas {
                    match replica.descriptor_variant {
                        ReplicaLocation::Memory(m) =>
                            println!("{key} in memory at {}", m.buffer_descriptor.transport_endpoint),
                        ReplicaLocation::LocalDisk(d) =>
                            println!("{key} on local disk at {:?}", d.client_id),
                        other => println!("{key} at {other:?}"),
                    }
                }
            }
            Err(StoreError::OperationFailed(-704)) => println!("{key} missing"),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
```

The read-only variants call the admin lookup RPCs without granting leases.
A returned TTL does not authorize a data read. Use `get_replica_list` or
`batch_get_replica_list` for normal lookup semantics. Each descriptor carries
the native fields for its tier. File-backed and shared KV variants may have
no worker endpoint.

- C++ method names use snake case in Rust. Explicit tenant overloads end in
  `_for_tenant`. The task-based offload notification is
  `notify_offload_success_for_tasks`. Pass C++ default arguments explicitly.
- Use `MooncakeStore::remove` for managed removal. Direct calls such as
  `MasterClient::remove` and `batch_remove` only update Master metadata.
  They bypass local hot-cache invalidation and KVCS cleanup. Coordinate these
  with other clients and storage backends before reusing a key.
- Weight RPCs and `list_tasks` use the tenant passed to `connect`, overriding
  any tenant in the request. Use a separate connection for each tenant.
  Tenant isolation requires a multi-tenant Master. A single-tenant Master
  maps these operations to `default` regardless of the client setting.
- `connect` generates a fresh client UUID. `fetch_tasks` dequeues assignments
  for that ID and marks them processing. Report each outcome with
  `mark_task_to_complete`. If you use `connect_with_id` to share an ID with a
  Store worker, coordinate consumption with its background poller.
- Batch calls such as `batch_remove(&keys, true)` and `batch_update_soft_pin(&keys, ttl_ms)`
  preserve individual results in input order. A TTL of zero clears a soft pin.
- `mooncake_store::master` contains the typed parameters and results for
  segments, placement, offload, promotion, cold writes, copy/move tasks,
  drain jobs, gather, Engram and weight management. Weight calls return
  `Result<Result<T, WeightManagementError>, StoreError>`.
- The low-level put and upsert APIs use `master::ReplicateConfig` with the
  full C++ placement options. Start, end and revoke only manage metadata.
  Complete the data transfer before publishing a write. Use the ordinary
  store methods for managed I/O. Segment and task lifecycle calls are for
  clients that own and coordinate those resources.
- The current Master does not register `CalcCacheStats`. As in C++,
  `calc_cache_stats()` returns `OperationFailed(-902)` (RPC not supported)
  against this server. `MountSSDSegment` has only a C++ declaration and
  no callable implementation. Use the appropriate local disk or NoF RPC
  for your segment type.
- Use a matching native library for new RPCs. An older shared library still
  supports existing operations with `dlopen`. Calling an extension that the
  library lacks returns `StoreError::LibraryLoad`. Rebuild the static library
  before using new methods under `link`. This binding introduces no change to
  the Master wire protocol.

## API reference

### `MooncakeStore`

#### `new() -> Result<MooncakeStore, StoreError>`

Allocate a new store handle (uninitialised). You must call `setup()` before any data operations.

#### `setup(...) -> Result<(), StoreError>`

Initialise the store client and establish connections.

Parameters:

- `local_hostname`: IP/hostname for this node.
- `metadata_server`: metadata URI, for example:
  - HTTP: `"http://127.0.0.1:8080/metadata"`
  - etcd: `"etcd://127.0.0.1:2379"`
- `global_segment_size`: per-segment size in bytes.
- `local_buffer_size`: local staging buffer size in bytes.
- `protocol`: transport protocol string (for example `"tcp"` / `"rdma"`).
- `device_name`: device selector; empty string means auto-select (when supported by the backend).
- `master_server_addr`: `mooncake_master` address, e.g. `"127.0.0.1:50051"`.

Returns `Ok(())` on success, otherwise `StoreError::OperationFailed(code)`.

#### `health_check() -> Result<(), StoreError>`

Connectivity health check. Returns `Ok(())` when the backend is reachable.

#### `put(key, value, config) -> Result<(), StoreError>`

Store `value` under `key`. This is a **copying** API: `value` is copied into store-managed buffers.

- `config`: optional replication settings (`ReplicateConfig`).

#### `get(key) -> Result<Vec<u8>, StoreError>`

Retrieve the full value for `key` into a newly allocated `Vec<u8>`.

Notes:

- Internally calls `get_size()` to allocate an exact-sized buffer, then `get_into()` to fill it.
- A missing key or backend failure can surface as `OperationFailed(...)` because the C API does not provide a distinct NotFound code in all paths.

#### `unsafe get_into(key, buffer, size) -> Result<i64, StoreError>`

Retrieve the value for `key` into a caller-provided buffer.

- **Returns**: number of bytes written on success.
- **Safety**: `buffer` must point to at least `size` bytes of writable valid memory.

#### `is_exist(key) -> Result<bool, StoreError>`

Existence check.

- `Ok(true)` if exists, `Ok(false)` if missing.
- Any other return code becomes `StoreError::OperationFailed(code)`.

#### `get_size(key) -> Result<i64, StoreError>`

Get the stored value size in bytes.

Important limitation:

- The underlying C API uses a single negative return code for multiple error conditions, so Rust surfaces errors as `OperationFailed(raw_code)` without distinguishing NotFound.

#### `get_hostname() -> Result<String, StoreError>`

Returns the registered segment name. With `P2PHANDSHAKE` over TCP or RDMA, the name is `host@client_id` and changes when the client restarts.

#### `remove(key, force) -> Result<(), StoreError>`

Remove a key.

- If `force = true`, the key is removed even if another client is reading it.

#### `remove_by_regex(pattern, force) -> Result<i64, StoreError>`

Remove keys matching a regex pattern. Returns number of removed keys.

#### `remove_all(force) -> Result<i64, StoreError>`

Remove **all** keys. Returns number of removed keys.

### Zero-copy APIs (advanced)

The Rust wrapper exposes zero-copy APIs that map directly to the underlying RDMA-capable C++ store.

#### `unsafe register_buffer(buffer, size) -> Result<(), StoreError>`

Register a memory region for zero-copy operations.

- **Safety**: `buffer` must remain valid and pinned until `unregister_buffer()` is called.
- This is required before calling `put_from()` or other registered-memory operations.

#### `unsafe unregister_buffer(buffer) -> Result<(), StoreError>`

Deregister a previously registered buffer.

#### `unsafe put_from(key, buffer, size, config) -> Result<(), StoreError>`

Store from a registered buffer.

- **Safety**: `buffer` must have been registered via `register_buffer()` and be at least `size` bytes.

### Batch APIs

Batch forms are useful when you want to amortize RPC overhead.

#### `unsafe batch_put_from(keys, buffers, sizes, config) -> Result<Vec<i32>, StoreError>`

Batch version of `put_from()`.

- **Returns**: per-key result codes (0 = success, non-zero = error code for that key).
- **Safety**: each `buffers[i]` must be registered and valid for `sizes[i]` bytes.

#### `unsafe batch_get_into(keys, buffers, sizes) -> Result<Vec<i64>, StoreError>`

Batch version of `get_into()`.

- **Returns**: per-key bytes written (≥ 0) or error code (< 0).
- **Safety**: each destination buffer must be writable and at least `sizes[i]` bytes.

#### `unsafe batch_put_from_multi_buffers(keys, buffers, config) -> Result<Vec<i32>, StoreError>`

One object per key from several registered buffers each: `buffers[i]` is a slice of `(pointer, size)` pairs whose bytes, in order, are the value of `keys[i]` (a KV block's per-layer slices, say).

- **Returns**: per-key result codes (0 = success, non-zero = error code for that key).
- **Safety**: every buffer must be registered and valid for its size.

#### `unsafe batch_get_into_multi_buffers(keys, buffers, prefer_alloc_in_same_node) -> Result<Vec<i64>, StoreError>`

The reverse: each key's value is read into its `(pointer, size)` pairs in order. `prefer_alloc_in_same_node` sends the buffers of a key that live in one segment as one transfer.

- **Returns**: per-key bytes written (≥ 0, the sum of the key's sizes) or error code (< 0).
- **Safety**: every buffer must be registered and writable for its size.

Example:

```rust
use std::ffi::c_void;

// One 8 MiB object held as four 2 MiB slices of registered memory.
let slices: Vec<(*mut c_void, usize)> =
    (0..4).map(|i| (unsafe { base.add(i << 21) } as *mut c_void, 1 << 21)).collect();
let put = unsafe { store.batch_put_from_multi_buffers(&["block"], &[&slices], None)? };
assert_eq!(put, vec![0]);
let got = unsafe { store.batch_get_into_multi_buffers(&["block"], &[&slices], false)? };
assert_eq!(got, vec![8 << 20]);
```

#### `batch_is_exist(keys) -> Result<Vec<bool>, StoreError>`

Batch existence check. Errors are returned as `OperationFailed(code)`.

### `ReplicateConfig`

Replication settings for write operations (`put`, `put_from`, `batch_put_from`).

Fields:

- `replica_num`: number of replicas (0 means “use server default”).
- `soft_pin_action`: soft-pin intent for the write, one of `SoftPinAction::Preserve` (default; keeps an existing unexpired deadline), `SoftPinAction::Enable` (commits a new soft pin when the write becomes readable), or `SoftPinAction::Disable` (removes an existing soft pin). A soft pin guards an object from eviction until a deadline fixed at write time; reads never extend it.
- `soft_pin_ttl_ms`: optional soft-pin TTL override in milliseconds. Only valid with `SoftPinAction::Enable`; `None` uses the master’s default TTL.
- `with_hard_pin`: never evict (hard pin).
- `preferred_segments`: whitelist of segment names that should host a replica.

Example:

```rust
use mooncake_store::{MooncakeStore, ReplicateConfig, SoftPinAction};

fn write_with_replication(store: &MooncakeStore) -> Result<(), mooncake_store::StoreError> {
    let cfg = ReplicateConfig {
        replica_num: 2,
        soft_pin_action: SoftPinAction::Enable,
        soft_pin_ttl_ms: None,
        with_hard_pin: false,
        preferred_segments: vec!["seg-a".to_string(), "seg-b".to_string()],
    };

    store.put("k", b"v", Some(&cfg))?;
    Ok(())
}
```

### `StoreError`

Errors returned by the Rust wrapper.

- `NullHandle`: store handle allocation failed.
- `InvalidString`: input string contained an interior `\0` (cannot form C string).
- `OperationFailed(i32)`: underlying C layer returned a non-zero / negative code.
- `NotFound`: convenience for consumers that implement a NotFound check externally.
- `InvalidArgument(String)`: wrapper-level argument validation failure (e.g. mismatched array lengths).

## Safety & thread-safety

- `MooncakeStore` is `Send + Sync` (the underlying C object is internally synchronised).
- Methods that accept raw pointers are marked `unsafe`:
  - You must uphold Rust aliasing and lifetime rules for buffers passed to FFI.
  - For zero-copy operations, buffers must be registered and remain valid until unregistered.
