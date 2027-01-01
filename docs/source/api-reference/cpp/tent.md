# TENT C++ API Reference

## Overview

This page summarizes the C++ APIs in `mooncake-transfer-engine/tent/include/tent/transfer_engine.h`.
It follows the same structure as the Transfer Engine API documentation.

For conceptual background, see [TENT Overview](../../design/tent/overview.md).

**Prerequisites and API modes**
- **Build** with `-DUSE_TENT=ON` to enable TENT.
- TENT provides two API surfaces:
  - **TENT-native API** (documented below).
  - **TE-compatible API** via the compatibility shim (set `MC_USE_TENT=1`). For TE-compatible API, see [TE C++ API Reference](transfer-engine.md)

**Core APIs vs Advanced APIs**
- Core APIs form the minimal path to move data: create the engine, register memory, open segments, submit transfers, and query status.
- Advanced APIs are optional; they help with segment export/import, notifications, and engine introspection.

## Key Differences from Transfer Engine

TENT redesigns the API surface based on different design goals. The following table summarizes the key differences and the rationale behind them.

| Aspect | Transfer Engine (TE) | TENT | Rationale |
|--------|---------------------|------|-----------|
| **Initialization** | Two-step: constructor + `init(metadata_conn_string, server_name, ...)` | Single-step: constructor with `Config` object or config file path | Simplifies initialization; centralizes configuration in a single place |
| **Transport Management** | Manual: `installTransport()`, `uninstallTransport()`, `getTransport()` | Removed from public API | TENT performs dynamic transport selection at runtime; applications should not manage transports directly |
| **Memory Allocation** | Not provided; users allocate memory externally | `allocateLocalMemory()` / `freeLocalMemory()` | Provides integrated memory management with automatic registration |
| **Memory Registration** | `registerLocalMemory(addr, len, location, remote_accessible, update_metadata)` | `registerLocalMemory(addr, size, Permission)` or `MemoryOptions` | Cleaner semantics; `Permission` replaces boolean flags; metadata updates are internal |
| **Segment Discovery** | Via metadata service; manual cache sync with `syncSegmentCache()` | Internal control plane (metadata type = `p2p` or central); no manual sync | Simplifies metadata management; discovery handled inside runtime |
| **Error Handling** | Mixed: some APIs return `int`, others return `Status` | Consistent: all APIs return `Status` | Uniform error handling across the API |
| **Topology/Introspection** | Exposed: `getLocalTopology()`, `getMetadata()`, `checkOverlap()`, etc. | Partially exposed: `getLocalTopology()`, `getLocalTopologyString()`, `getNicLoadStats()` | Topology discovery is exposed; `TransferMetadata` internals remain private |

### Design Philosophy

1. **Declarative over Imperative**: Applications describe *what* data to move, not *how* to move it. Transport selection, path optimization, and failure handling are delegated to the TENT runtime.

2. **Single Initialization**: Instead of a two-phase `constructor + init()` pattern, TENT uses configuration objects that fully describe the engine state at construction time.

3. **Internal Metadata Management**: TENT does not expose metadata internals (`TransferMetadata`). Segment discovery is handled by the control plane (P2P or central), and the cache is managed automatically. Read-only topology snapshots are available via `getLocalTopology()` and `getLocalTopologyString()`.

4. **Consistent Error Model**: All TENT APIs return `Status` objects, eliminating the mixed `int` / `Status` return types in TE.

## API Mapping: TE to TENT

For users migrating from Transfer Engine, the following table shows how TE APIs map to TENT APIs. TENT provides a backward-compatible shim (`MC_USE_TENT=1`) that allows existing TE code to run on the TENT runtime.

| Transfer Engine API | TENT API | Notes |
|---------------------|----------|-------|
| **Initialization** |||
| `TransferEngine(auto_discover)` | `TransferEngine()` | TENT ignores `auto_discover`; discovery is always automatic |
| `init(conn_string, server_name, ip, port)` | Constructor with `Config` | Config sets `metadata_type`, `metadata_servers`, `local_segment_name` |
| `freeEngine()` | Destructor | Resources released automatically on destruction |
| **Transport** |||
| `installTransport(proto, args)` | *Not available* | Transport selection is internal to TENT |
| `uninstallTransport(proto)` | *Not available* | — |
| `getTransport(proto)` | *Not available* | — |
| **Memory** |||
| `registerLocalMemory(addr, len, location, remote_accessible, update_metadata)` | `registerLocalMemory(addr, size, MemoryOptions)` | `MemoryOptions.location` replaces `location`; `MemoryOptions.perm` replaces `remote_accessible` |
| `unregisterLocalMemory(addr, update_metadata)` | `unregisterLocalMemory(addr)` | Metadata update is internal |
| `registerLocalMemoryBatch(buffer_list, location)` | `registerLocalMemory(addr_list, size_list, MemoryOptions)` | Batch API uses vectors instead of `BufferEntry` |
| `unregisterLocalMemoryBatch(addr_list)` | `unregisterLocalMemory(addr_list)` | — |
| *Not available* | `allocateLocalMemory(addr, size, location)` | TENT-only: allocates and registers in one call |
| *Not available* | `freeLocalMemory(addr)` | TENT-only: frees allocated memory |
| **Segment** |||
| `openSegment(segment_name)` → returns handle | `openSegment(handle, segment_name)` → via output param | Return style differs; `Status` indicates success/failure |
| `closeSegment(handle)` | `closeSegment(handle)` | Same semantics |
| `removeLocalSegment(segment_name)` | *Not available* | Segment lifecycle managed internally |
| `CheckSegmentStatus(sid)` | *Not available* | Status checking is internal |
| `syncSegmentCache(segment_name)` | *Not available* | Cache sync is automatic |
| *Not available* | `exportLocalSegment(shared_handle)` | Declared in TENT API but currently not implemented |
| *Not available* | `importRemoteSegment(handle, shared_handle)` | Declared in TENT API but currently not implemented |
| `getSegmentInfo(handle, info)` | `getSegmentInfo(handle, info)` | Same semantics |
| **Batch & Transfer** |||
| `allocateBatchID(batch_size)` | `allocateBatch(batch_size)` | Renamed |
| `freeBatchID(batch_id)` | `freeBatch(batch_id)` | Renamed |
| `submitTransfer(batch_id, entries)` | `submitTransfer(batch_id, request_list)` | `TransferRequest` → `Request` |
| *Not available* | `cancelTransfer(batch_id, task_id)` | TENT-only: best-effort cancellation for queued, RDMA, HP_TCP, and UB tasks |
| `submitTransferWithNotify(batch_id, entries, notify_msg)` | `submitTransfer(batch_id, request_list, notifi)` | Unified API with optional notification |
| `getTransferStatus(batch_id, task_id, status)` | `getTransferStatus(batch_id, task_id, status)` | Same |
| `getBatchTransferStatus(batch_id, status)` | `getTransferStatus(batch_id, status)` | Overloaded; single `TransferStatus` output = overall status |
| *Not available* | `getTransferStatus(batch_id, status_list)` | TENT-only: get all task statuses at once |
| **Notification** |||
| `sendNotifyByID(target_id, notify_msg)` | `sendNotification(target_id, notifi)` | Renamed; uses `Notification` struct |
| `sendNotifyByName(remote_agent, notify_msg)` | `openSegment()` + `sendNotification()` | TENT requires explicit segment handle |
| `getNotifies(notifies)` | `receiveNotification(notifi_list)` | Renamed; uses `Notification` struct |
| **Introspection** |||
| `getLocalIpAndPort()` | `getRpcServerAddress()` + `getRpcServerPort()` | Split into two methods |
| `getRpcPort()` | `getRpcServerPort()` | Same |
| `getMetadata()` | *Not available* | Metadata internals not exposed |
| `getLocalTopology()` | `getLocalTopology()` | Returns live local `Topology` (`nics`/`mems`); `getLocalTopologyString()` dumps JSON |
| `checkOverlap(addr, length)` | *Not available* | — |
| `setAutoDiscover(auto_discover)` | *Not available* | Always enabled (ignored under `MC_USE_TENT`) |
| `setWhitelistFilters(filters)` | *Not available* | Configure via `Config` |
| `TransferEngine(const TransferEngineConfig&)` | `TransferEngine(std::shared_ptr<Config>)` | Different configuration types; under `MC_USE_TENT` the classic constructor uses only `whitelist_filters` and `rdma_notify_enabled`: `false` sets `transports/rdma/endpoint/enable_notifications` to `false`, taking precedence over `MC_TENT_CONF`, and `true` leaves it to TENT |
| `config()` | *Not available* | Under `MC_USE_TENT` only `whitelist_filters` and `rdma_notify_enabled` are filled in |
| `numContexts()` | *Not available* | — |
| *Not available* | `available()` | TENT-only: check if engine initialized successfully |
| *Not available* | `getSegmentName()` | TENT-only: get local segment name |

### Using the Backward-Compatible Shim

Existing Transfer Engine code can run on TENT by setting the environment variable:

```bash
export MC_USE_TENT=1
```

When this variable is set, the `mooncake::TransferEngine` class internally delegates to `mooncake::tent::TransferEngine`. Most TE APIs are translated automatically. APIs that have no TENT equivalent (e.g., `installTransport`, `getMetadata`) become no-ops or return placeholder values.

Passing a NIC priority matrix through `installTransport(..., args)` is **not** supported under TENT. Configure custom topology via `MC_TENT_CONF` or `MC_CUSTOM_TOPO_JSON` instead (see below).

### TCP Worker Configuration

For standard TCP, `transports/tcp/max_concurrent_tasks` controls the worker
thread count and must be greater than zero. A zero value makes TCP installation
return `InvalidArgument`; it does not select an automatic worker count.

Standard TCP data RPCs use process and buffer-registration identities. Legacy
v1 clients cannot send those identities, so a new server rejects v1 data RPCs
by default. A TENT peer normally acts as both client and server, so a rolling
upgrade requires two passes. In the first pass, set
`transports/tcp/allow_unsafe_legacy_data_rpc` to `true` on each upgraded peer
and restart or reinstall TENT on that peer. After every peer supports v2, set
the option back to `false` and perform a second rolling restart or reinstall.
The option is read by `TcpTransport::install()`; changing the configuration
alone does not affect a running transport.
Compatibility mode still requires every server-local buffer to have a current
TCP registration and holds its lease for the full copy; it relaxes wire
identity only, not unregister lifetime safety.

### TPU Worker Configuration

For TPU staging copies, `transports/tpu/max_concurrent_tasks` controls the
worker thread count of `TpuTransport`'s local HBM ↔ host DRAM copy pool
(default `4`, valid range `> 0`). A zero or negative value makes `TpuTransport`
installation return `InvalidArgument`.

### NVLink CUDA IPC Compatibility

TENT `NVLinkTransport` encodes CUDA IPC segment metadata (`base_ptr`,
`alloc_size`, and the serialized `cudaIpcMemHandle_t`) as JSON in
`BufferDesc::transport_attrs[NVLINK]`, leaving `BufferDesc::addr` and
`BufferDesc::length` as the registered logical range. Upgraded importers still
accept legacy descriptors that store the IPC handle in `BufferDesc::shm_path`.
Older importers cannot read descriptors from upgraded exporters because they
route any non-empty `transport_attrs[NVLINK]` entry to `mapVmmMemory()` (which
expects a `<pid>-<fd>` VMM handle) and use `BufferDesc::addr` as the
`cudaMalloc` base address for IPC offset arithmetic.

Upgrade all same-host TENT NVLink peers together, or upgrade all importers
before any exporter when those roles are strictly separate. Mixed-version
transfers from an upgraded exporter to an older importer are not supported.

(custom-nic-priority-matrix)=
### Custom NIC Priority Matrix

TENT accepts the same classic Transfer Engine priority-matrix JSON format:

```json
{
  "cpu:0": [["mlx5_0"], ["mlx5_1"]],
  "cpu:1": [["mlx5_1"], ["mlx5_0"]],
  "cuda:0": [["mlx5_0"], ["mlx5_1"]]
}
```

Keys must match discovered location names (`cpu:N`, `cuda:N`, `hip:N` on AMD).
TENT accepts the legacy AMD prefix `rocm:N` when parsing matrices so existing
configs keep working — such keys are canonicalized to `hip:N` on load, and
specifying both `rocm:N` and `hip:N` for the same device is rejected as a
conflict. Discovery and dumps emit `hip:N`, matching classic TE.

Preferred HCAs map to topology rank 0; available/fallback HCAs map to rank 1.

Configuration priority (highest first):

1. Inline matrix in `MC_TENT_CONF` / `Config`: `topology/priority_matrix`
2. File path: `topology/custom_json_path` (also set by `MC_CUSTOM_TOPO_JSON`)
3. Automatic topology discovery

**Inline example (`MC_TENT_CONF`):**

```json
{
  "topology": {
    "priority_matrix": {
      "cpu:0": [["mlx5_0"], ["mlx5_1"]],
      "cuda:0": [["mlx5_0"], ["mlx5_1"]]
    }
  }
}
```

**Path example:**

```json
{
  "topology": {
    "custom_json_path": "/etc/mooncake/nic_priority_matrix.json"
  }
}
```

```bash
export MC_CUSTOM_TOPO_JSON=/etc/mooncake/nic_priority_matrix.json
```

A topology file may also use TENT's native `{"nics":[...],"mems":[...]}` format when loaded via `custom_json_path` / `MC_CUSTOM_TOPO_JSON`. If loading or parsing fails, TENT falls back to auto-discovery.

## Core APIs

### Core Usage Path (C++)

Most integrations follow a short, repeatable path: create the engine, register local memory, open a target segment, submit a batch transfer, poll status, and finally free resources. A minimal example is shown below.

```cpp
#include "tent/transfer_engine.h"

using mooncake::tent::TransferEngine;
using mooncake::tent::Request;
using mooncake::tent::TransferStatus;
using mooncake::tent::SegmentID;
using mooncake::tent::BatchID;

// Create engine (loads config from default path or environment)
TransferEngine engine;
if (!engine.available()) {
    // handle initialization failure
}

// Allocate and register local memory
void* local_addr = nullptr;
size_t length = 1024 * 1024;  // 1MB
engine.allocateLocalMemory(&local_addr, length, "cuda:0");

// Open remote segment
SegmentID remote_segment;
engine.openSegment(remote_segment, "remote_node");

// Prepare transfer request
Request req{};
req.opcode = Request::WRITE;
req.source = local_addr;
req.target_id = remote_segment;
req.target_offset = 0;
req.length = length;

// Allocate batch and submit transfer
BatchID batch = engine.allocateBatch(1);
engine.submitTransfer(batch, {req});

// Poll for completion
TransferStatus status;
do {
    engine.getTransferStatus(batch, status);
} while (status.s == mooncake::tent::PENDING);

// Cleanup
engine.freeBatch(batch);
engine.closeSegment(remote_segment);
engine.freeLocalMemory(local_addr);
```

### Constructors

```cpp
TransferEngine();
TransferEngine(const std::string config_path);
TransferEngine(std::shared_ptr<Config> config);
```

Constructs a TENT Transfer Engine instance.

- Default constructor: Loads configuration from the default path or environment variables.
- `config_path`: Path to a JSON configuration file.
- `config`: A pre-constructed `Config` object for programmatic configuration.

The engine is ready to use after construction if `available()` returns `true`.

### Types

#### Request

The core API provided by TENT is submitting a group of asynchronous `Request` tasks through the `submitTransfer` interface, and querying their status through the `getTransferStatus` interface.

```cpp
struct Request {
    enum OpCode { READ, WRITE };
    OpCode opcode;
    void* source;
    SegmentID target_id;
    uint64_t target_offset;
    size_t length;
    int priority = PRIO_HIGH;
    std::optional<std::string> policy_name;
    TransportType transport_hint = UNSPEC;
    uint64_t deadline_ns = 0;
    IntentType intent_type = IntentType::INTENT_UNSPEC;
    void* producer_event = nullptr;
};
```

- `opcode`: `READ` copies data from `<target_id, target_offset>` to `source`; `WRITE` copies data from `source` to `<target_id, target_offset>`.
- `source`: Local buffer address, must be registered via `registerLocalMemory` or allocated via `allocateLocalMemory`.
- `target_id`: Segment ID obtained from `openSegment`.
- `target_offset`: Offset within the target segment.
- `length`: Number of bytes to transfer.
- `priority`: Scheduling priority. Used by the QoS layer; see [qos.md](../../design/tent/qos.md).
- `policy_name`: Optional. When set, the request matches the named entry instead of the first-matching policy.
- `transport_hint`: Optional. `UNSPEC` (default) defers to `TransportSelector`. Any other `TransportType` pins this request onto that transport for its first try (provided the matched policy permits it).
- `deadline_ns`: Optional absolute `std::chrono::steady_clock` deadline in nanoseconds (`0` = none). Used for MLU feasibility metrics, admission-queue ordering/promotion/drop, and RDMA deadline bandwidth arbitration; see [deadline-scheduling.md](../../design/tent/deadline-scheduling.md).
- `intent_type`: Optional transfer intent (`INTENT_UNSPEC` by default) used by intent-based policy binding in `TransportSelector`.
- `producer_event`: Optional producer-completion event (e.g., `cudaEvent_t` on CUDA platforms) to order the copy after prior device work. Requests whose route cannot honor it (including staged routes) are rejected.

#### TransferStatus

```cpp
enum TransferStatusEnum {
    INITIAL,    // Not yet started
    PENDING,    // Transfer in progress
    INVALID,    // Invalid parameters
    CANCELED,   // Transfer canceled
    COMPLETED,  // Transfer completed successfully
    TIMEOUT,    // Transfer timed out
    FAILED      // Transfer failed
};

struct TransferStatus {
    TransferStatusEnum s;
    size_t transferred_bytes;
};
```

- `s`: Current status of the transfer.
- `transferred_bytes`: Number of bytes successfully transferred (lower bound).

### Data Transfer

#### TransferEngine::allocateBatch

```cpp
BatchID allocateBatch(size_t batch_size);
```

Allocates a `BatchID` that can hold up to `batch_size` transfer requests.

- `batch_size`: Maximum number of requests that can be submitted under this batch.
- Return value: A valid `BatchID` on success.

#### TransferEngine::submitTransfer

```cpp
Status submitTransfer(BatchID batch_id,
                      const std::vector<Request>& request_list);
```

Submits transfer requests to the specified batch. Requests are executed asynchronously.

- `batch_id`: The batch to submit requests to.
- `request_list`: Vector of `Request` objects.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

#### TransferEngine::getTransferStatus

```cpp
// Get status of a single task
Status getTransferStatus(BatchID batch_id, size_t task_id,
                         TransferStatus& status);

// Get status of all tasks in a batch
Status getTransferStatus(BatchID batch_id,
                         std::vector<TransferStatus>& status_list);

// Get overall batch status
Status getTransferStatus(BatchID batch_id, TransferStatus& overall_status);
```

Queries the status of transfer requests.

- `batch_id`: The batch to query.
- `task_id`: Index of the specific task (for single-task query).
- `status` / `status_list` / `overall_status`: Output parameter(s) for status.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

#### TransferEngine::cancelTransfer

```cpp
Status cancelTransfer(BatchID batch_id, size_t task_id);
```

Requests best-effort cancellation of one public task. A task still waiting in
the TENT admission queue becomes `CANCELED` without being dispatched. For RDMA,
workers suppress slices they observe before `ibv_post_send`; work already
posted to a QP is allowed to drain and may complete successfully. Consequently,
the API returning `OK` means the cancellation request was accepted, not that
the task is already terminal. Continue polling `getTransferStatus` before
calling `freeBatch`.

Cancellation is idempotent. Merged public tasks share one physical transfer,
so canceling any alias cancels the shared task. Currently `RDMA`, `HP_TCP`, and
`UB` implement `supportsCancellation() == true` and `cancelTransferTask()`;
direct cancellation of staging or other transports returns
`Status::NotImplemented`.

#### TransferEngine::waitTransfer

```cpp
Status waitTransfer(BatchID batch_id,
                    std::vector<TransferStatus>* status_list = nullptr,
                    uint64_t timeout_ms = 0);
```

Blocks until every task in the batch reaches a terminal state (or `timeout_ms`
elapses; `0` waits forever). On timeout, queued tasks are canceled and in-flight
tasks are asked to stop; callers must confirm tasks are no longer `PENDING`
before reusing buffers.

#### TransferEngine::waitBatchOnStream

```cpp
Status waitBatchOnStream(BatchID batch_id, void* stream);
```

Orders a non-default device stream behind all submitted tasks in the batch.
Once a transport wait starts, the batch remains sealed even on error; if the
call fails, confirm completion on the host before reusing buffers.

#### TransferEngine::progressBatch

```cpp
Status progressBatch(BatchID batch_id, TransferStatus& overall_status);
```

Non-blocking single progress step on a batch. Unlike `getTransferStatus`, this
always allows internal failover/resubmit regardless of
`enable_auto_failover_on_poll`.

#### TransferEngine::tryParallelBatchTransfer / transferSyncBatch / transferSyncArrays

```cpp
std::optional<Status> tryParallelBatchTransfer(
    SegmentID peer, size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline,
    std::span<uint8_t> states, BatchTransferInfo* out_info = nullptr);

Status transferSyncBatch(
    SegmentID peer, size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline,
    std::span<uint8_t> states, BatchTransferInfo* out_info = nullptr);

Status transferSyncArrays(std::span<const uint64_t> sources,
                          std::span<const uint64_t> destinations,
                          std::span<const uint64_t> lengths, SegmentID peer,
                          Request::OpCode opcode, std::span<uint8_t> states,
                          uint64_t timeout_ms = 0);

bool supportsParallelBatchSubmit(SegmentID peer) const;
bool isBatchSubmitEligible(size_t count) const;
```

Opt-in synchronous batch-submit helpers for independent transfers to one peer.
Check per-request `states` (and `BatchTransferInfo::all_drained` before
reusing buffers on error); `Status::OK()` alone does not guarantee every
individual transfer succeeded.

#### TransferEngine::freeBatch

```cpp
Status freeBatch(BatchID batch_id);
```

Releases a batch. All transfers in the batch must be completed before calling this.

- `batch_id`: The batch to release.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

### Memory Management

#### TransferEngine::allocateLocalMemory

```cpp
Status allocateLocalMemory(void** addr, size_t size,
                           Location location = kWildcardLocation);

// Advanced version with MemoryOptions
Status allocateLocalMemory(void** addr, size_t size,
                           MemoryOptions& options);
```

Allocates memory that is automatically registered for transfers.

- `addr`: Output pointer to the allocated memory.
- `size`: Size in bytes to allocate.
- `location`: Device location hint (e.g., `"cuda:0"`, `"cpu:0"`, or `"*"` for auto-detect).
- `options`: Advanced options including location, permission, and transport type.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

#### TransferEngine::freeLocalMemory

```cpp
Status freeLocalMemory(void* addr);
```

Frees memory previously allocated with `allocateLocalMemory`.

- `addr`: Pointer to the memory to free.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

If freeing an SHM allocation fails during cleanup, retry `freeLocalMemory`
with the same address. The backing name may already have been removed, so
do not re-register the allocation while cleanup is pending.

#### TransferEngine::registerLocalMemory

```cpp
Status registerLocalMemory(void* addr, size_t size,
                           Permission permission = kGlobalReadWrite);

// Batch registration
Status registerLocalMemory(std::vector<void*> addr_list,
                           std::vector<size_t> size_list,
                           Permission permission = kGlobalReadWrite);

// Advanced version with MemoryOptions
Status registerLocalMemory(void* addr, size_t size, MemoryOptions& options);

// Batch registration with MemoryOptions
Status registerLocalMemory(std::vector<void*> addr_list,
                           std::vector<size_t> size_list,
                           MemoryOptions& options);
```

Registers externally allocated memory for use in transfers.

- `addr`: Starting address of the memory region.
- `size`: Size in bytes.
- `permission`: Access permission (`kLocalReadWrite`, `kGlobalReadOnly`, `kGlobalReadWrite`).
- `addr_list` / `size_list`: For batch registration of multiple buffers.
- `options`: Advanced options for fine-grained control.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

#### TransferEngine::mapRemoteMemory / unmapRemoteMemory

```cpp
Status mapRemoteMemory(SegmentID peer, void* gva, size_t size,
                       TransportType type = UNSPEC);

Status unmapRemoteMemory(SegmentID peer, void* gva,
                         TransportType type = UNSPEC);
```

Maps or unmaps a published global VA (GVA) region from `peer` on the caller's
current device (supported on `NVLINK` and `MNNVL` for CUDA VMM regions, and on
`MEMFABRIC` when its GVA mode is enabled). Both calls take the published region
base.

#### TransferEngine::unregisterLocalMemory

```cpp
Status unregisterLocalMemory(void* addr, size_t size = 0);

// Batch unregistration
Status unregisterLocalMemory(std::vector<void*> addr_list,
                             std::vector<size_t> size_list = {});
```

Unregisters previously registered memory.

When the Fabric backend removes a local registration, it stops admitting new
locally submitted transfers that use that registration and waits for already
admitted local transfers to finish planning and any provider operations to
complete. If unregistration times out, confirm the outstanding transfers have
finished before freeing or reusing the memory. A successful unregistration retry
alone does not confirm that those transfers have finished.

- `addr`: Starting address of the memory region.
- `size`: Size in bytes (optional, can be 0 if the engine tracks it).
- Return value: `Status::OK()` on success; otherwise a non-OK status.

### Segment Management

#### TransferEngine::openSegment

```cpp
Status openSegment(SegmentID& handle, const std::string& segment_name);
```

Opens a segment by name and returns a handle for use in transfers.

- `handle`: Output parameter for the segment ID.
- `segment_name`: Name of the segment to open (typically the remote node name).
- Return value: `Status::OK()` on success; otherwise a non-OK status.

#### TransferEngine::closeSegment

```cpp
Status closeSegment(SegmentID handle);
```

Closes a previously opened segment.

- `handle`: The segment ID to close.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

#### TransferEngine::getSegmentInfo

```cpp
Status getSegmentInfo(SegmentID handle, SegmentInfo& info);
```

Retrieves information about a segment.

- `handle`: The segment ID.
- `info`: Output parameter containing segment details (type, buffers).
- Return value: `Status::OK()` on success; otherwise a non-OK status.

## Advanced APIs

These APIs are optional; use them for segment export/import, notifications, or engine introspection.

### Segment Export and Import

Reserved for future use. These APIs are declared but currently return
`Status::NotImplemented`.

#### TransferEngine::exportLocalSegment

```cpp
Status exportLocalSegment(std::string& shared_handle);
```

Exports the local segment as a shareable handle string.

- `shared_handle`: Output string that can be passed to remote nodes.
- Return value: Currently returns `Status::NotImplemented`.
- Typical use: Share segment information through an external channel (e.g., gRPC, Redis).

#### TransferEngine::importRemoteSegment

```cpp
Status importRemoteSegment(SegmentID& handle,
                           const std::string& shared_handle);
```

Imports a remote segment from a shared handle string.

- `handle`: Output segment ID.
- `shared_handle`: The handle string obtained from `exportLocalSegment` on the remote side.
- Return value: Currently returns `Status::NotImplemented`.

### Notifications

TENT supports lightweight notifications to coordinate data movement between nodes.

#### TransferEngine::submitTransfer (with notification)

```cpp
Status submitTransfer(BatchID batch_id,
                      const std::vector<Request>& request_list,
                      const Notification& notifi);
```

Submits transfers and sends a notification upon completion.

- `notifi`: A `{name, msg}` payload delivered to the receiver when the transfer completes.
- Typical use: Signal that transferred data is ready for consumption.

#### TransferEngine::sendNotification

```cpp
Status sendNotification(SegmentID target_id, const Notification& notifi);
```

Sends a notification to a specific segment without data transfer.

- `target_id`: The segment to notify.
- `notifi`: The notification payload.
- Return value: `Status::OK()` on success; otherwise a non-OK status.

Over RDMA, every endpoint has a notification QP and a 16 MiB receive buffer, set
up with the data connection. The first notification an endpoint sends also
allocates and registers a 16 MiB send buffer, so it takes a few milliseconds
longer than later ones. Setting `transports/rdma/endpoint/enable_notifications`
to `false` (default `true`) skips all of this and saves the memory. Notifications
to and from such an engine then go over RPC when `notification/rpc_fallback` is
`true` (the default), and fail otherwise. Peers with different settings work
together: a pair where either side has no notification QP uses RPC.

#### TransferEngine::receiveNotification

```cpp
Status receiveNotification(std::vector<Notification>& notifi_list);
```

Receives pending notifications from peers.

- `notifi_list`: Output vector of received notifications. The vector is cleared on entry, so each call reports only what that call delivered; a caller reusing one buffer across polls does not see the previous batch again. (Note that the classic Transfer Engine's `getNotifies()` appends instead of replacing.)
- Return value: `Status::OK()` on success; otherwise a non-OK status.
- Typical use: Polling loop to trigger follow-up actions on received data.

### Engine Introspection

#### TransferEngine::available

```cpp
bool available() const;
```

Returns `true` if the engine was initialized successfully and is ready for use.

#### TransferEngine::getSegmentName

```cpp
const std::string getSegmentName() const;
```

Returns the local segment name (node identifier).

#### TransferEngine::getRpcServerAddress

```cpp
const std::string getRpcServerAddress() const;
```

Returns the RPC server address for this engine instance.

#### TransferEngine::getRpcServerPort

```cpp
uint16_t getRpcServerPort() const;
```

Returns the RPC server port for this engine instance.

#### TransferEngine::getLocalTopology

```cpp
std::shared_ptr<Topology> getLocalTopology() const;
```

Returns the live local topology (`nics` and `mems`), or empty if unavailable.

#### TransferEngine::getLocalTopologyString

```cpp
std::string getLocalTopologyString() const;
```

Returns the native `{"nics","mems"}` JSON dump (including priority ranks), or
`"{}"` if empty.

#### TransferEngine::getNicLoadStats

```cpp
Status getNicLoadStats(std::vector<NicLoadStats>& stats) const;
```

Returns a pull-based snapshot of per-NIC inflight bytes and EWMA bandwidth.

#### TransferEngine::probePeerAliveByID

```cpp
Status probePeerAliveByID(SegmentID target_id);
```

Probes whether the peer segment identified by `target_id` is alive.

## Type Reference

### Permission

```cpp
enum Permission {
    kLocalReadWrite,   // Only local access
    kGlobalReadOnly,   // Remote read access
    kGlobalReadWrite,  // Remote read/write access
};
```

### Location

```cpp
using Location = std::string;
const static std::string kWildcardLocation = "*";
```

Location strings identify device affinity: `"cpu:0"`, `"cuda:0"`, `"hip:0"`, etc. Use `"*"` for automatic detection. On AMD GPUs the canonical prefix is `hip:` (same as classic TE). The legacy TENT prefix `rocm:` is still accepted when parsing locations and custom NIC matrices.

In an {ref}`XPU-enabled build <build-with-intel-xpu>`, Intel GPU device memory
uses `"xpu:N"`; bare `"xpu"` means device 0. Host and shared USM are classified
as CPU memory.

### TransportType

```cpp
enum TransportType : int {
    UNSPEC = 0,
    RDMA,
    MNNVL,
    SHM,
    NVLINK,
    GDS,
    IOURING,
    TCP,
    AscendDirect,
    SUNRISE_LINK,
    TPU,
    UB,
    MPCOMM,
    HP_TCP,
    XPU,
    HYLINK,
    FABRIC,
    MLU,
    MEMFABRIC,
    // Sentinel: must remain the last enumerator.
    kNumTransportTypes,
};
```

Transport types used internally by TENT. Applications typically do not need to specify these directly.

### MemoryOptions

```cpp
struct MemoryOptions {
    Location location = kWildcardLocation;
    Permission perm = kGlobalReadWrite;
    TransportType type = UNSPEC;
    std::string shm_path = "";
    size_t shm_offset = 0;
    bool internal = false;
    uint64_t global_address = 0;
};
```

Advanced options for memory allocation and registration.

### SegmentInfo

```cpp
struct SegmentInfo {
    enum Type { Memory, File };
    struct Buffer {
        uint64_t base, length;
        Location location;
    };
    Type type;
    std::vector<Buffer> buffers;
};
```

Information about a segment, including its type and registered buffers.

### Notification

```cpp
struct Notification {
    std::string name;
    std::string msg;
};
```

Lightweight notification payload for coordination between nodes.

### Status

The `Status` class is used for error handling throughout the API. Key methods:

```cpp
bool ok() const;           // Returns true if operation succeeded
std::string ToString() const;  // Human-readable error description

// Common status factory methods
static Status OK();
static Status InvalidArgument(std::string_view msg);
static Status InternalError(std::string_view msg);
// ... and more
```
