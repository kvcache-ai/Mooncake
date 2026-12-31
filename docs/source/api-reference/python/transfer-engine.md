# Transfer Engine Python API

## Overview

The Transfer Engine Python API provides a high-level interface for efficient data transfer between distributed systems using RDMA (Remote Direct Memory Access) and other transport protocols. It enables fast, low-latency data movement between nodes in a cluster.

For examples and interfaces beyond the Python API (C/C++, Golang, Rust), see
[Using Transfer Engine in Your Projects](../../design/transfer-engine/index.md#using-transfer-engine-in-your-projects).

## Installation

Install the Mooncake Transfer Engine package from PyPI, which includes both Mooncake Transfer Engine and Mooncake Store Python bindings:

```bash
pip install mooncake-transfer-engine
```

📦 **Package Details**: [https://pypi.org/project/mooncake-transfer-engine/](https://pypi.org/project/mooncake-transfer-engine/)

## Quick Start

See the [Transfer Engine Python quick start](../../design/transfer-engine/index.md#using-transfer-engine-in-your-projects)
for a complete example of setting up and using the Transfer Engine API directly.

## API Reference

### Class: TransferEngine

The main class that provides all transfer engine functionality.

#### Constructor

```python
TransferEngine()
```

Creates a new TransferEngine instance with default settings.

### Class: TransferNotify

A class representing a transfer notification message.

#### Constructor

```python
TransferNotify()
TransferNotify(name, msg)
```

**Constructor Parameters:**
- `name` (str): The notification name/identifier
- `msg` (str): The notification message content

### Enums: TransferOpcode

```python
TransferOpcode.Read   # Read operation
TransferOpcode.Write  # Write operation
```

### Scatter Transfer Completion

`ScatterTransferTicket` keeps the native operation alive and exposes:

- `status`: `COMPLETED`, `FAILED_DRAINED`, or `COMPLETION_UNKNOWN`.
- `drained`: whether the native operation reached a terminal state.
- `drain(timeout_ms)`: wait again for an unknown operation to become terminal.

### Initialization Methods

For both methods, passing `"tcp"` as the protocol selects TCP on the classic
engine and skips RDMA device discovery, even when `device_name` is set.
The existing `MC_FORCE_SHM` override still selects SHM alone in single-protocol
builds unless `MC_FORCE_TCP` is also set.

#### initialize()

```python
initialize(local_hostname, metadata_server, protocol, device_name)
```

Initializes the transfer engine with basic configuration.

**Parameters:**
- `local_hostname` (str): The hostname and port of the local server (e.g., "127.0.0.1:12345")
- `metadata_server` (str): The metadata server connection string (e.g., "127.0.0.1:2379" or "etcd://127.0.0.1:2379")
- `protocol` (str): The transport protocol to use ("rdma", "tcp", etc.)
- `device_name` (str): Comma-separated list of device names to filter, or empty string for all devices

**Returns:**
- `int`: 0 on success, negative value on failure

#### initialize_ext()

```python
initialize_ext(local_hostname, metadata_server, protocol, device_name, metadata_type)
```

Initializes the transfer engine with extended configuration including metadata type specification.

**Parameters:**
- `local_hostname` (str): The hostname and port of the local server
- `metadata_server` (str): The metadata server connection string
- `protocol` (str): The transport protocol to use
- `device_name` (str): Comma-separated list of device names to filter
- `metadata_type` (str): The type of metadata server ("etcd", "p2p", etc.)

**Returns:**
- `int`: 0 on success, negative value on failure

### Engine Information

#### get_engine()

```python
get_engine()
```

Gets the inner transfer engine instance, which can be reused for mooncake store.

**Returns:**
- `InnerTransferEngine`: The inner transfer engine

#### get_rpc_port()

```python
get_rpc_port()
```

Gets the RPC port that the transfer engine is listening on.

**Returns:**
- `int`: The RPC port number

### Buffer Management

#### allocate_managed_buffer()

```python
allocate_managed_buffer(length)
```

Allocates a managed buffer of the specified size using a buddy allocation system for efficient memory management.

**Parameters:**
- `length` (int): The size of the buffer to allocate in bytes

**Returns:**
- `int`: The memory address of the allocated buffer as an integer, or 0 on failure

#### free_managed_buffer()

```python
free_managed_buffer(buffer_addr, length)
```

Frees a previously allocated managed buffer.

**Parameters:**
- `buffer_addr` (int): The memory address of the buffer to free
- `length` (int): The size of the buffer in bytes

**Returns:**
- `int`: 0 on success, negative value on failure

#### get_first_buffer_address()

```python
get_first_buffer_address(segment_name)
```

Gets the address of the first buffer in a specified segment.

**Parameters:**
- `segment_name` (str): The name of the segment

**Returns:**
- `int`: The memory address of the first buffer in the segment, or 0 if the segment is not found or has no registered buffers

### Data Transfer Operations

```{note}
The optional `transport_hint` argument pins the request onto a named transport (`"rdma"`, `"tcp"`, ...), overriding policy-driven selection for that one call. **TENT backend only** (`MC_USE_TENT=1`); silently ignored on the classic backend. See [TENT transport selector](../../design/tent/transport-selector.md) for more details.

The optional `nic_hint` argument prefers a named local RNIC (for example,
`"mlx5_3"`) for that call. **Classic RDMA only**; the Python boundary resolves
it to an index in the local topology. An empty, unknown, or unavailable device
falls back to normal topology-based selection. The hint affects initial
submission only; it is advisory rather than a hard pin for an in-flight slice.
For example: `engine.batch_transfer_sync_read(..., nic_hint="mlx5_3")`.
```

#### transfer_sync_write()

```python
transfer_sync_write(target_hostname, buffer, peer_buffer_address, length, transport_hint="", nic_hint="")
```

Performs a synchronous write operation to transfer data from local buffer to remote buffer.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffer` (int): The local buffer address
- `peer_buffer_address` (int): The remote buffer address
- `length` (int): The number of bytes to transfer
- `transport_hint` (str, optional): TENT-only per-request transport pin. See the note above. Default `""` (policy-driven).

**Returns:**
- `int`: 0 on success, negative value on failure

#### transfer_sync_read()

```python
transfer_sync_read(target_hostname, buffer, peer_buffer_address, length, transport_hint="", nic_hint="")
```

Performs a synchronous read operation to transfer data from remote buffer to local buffer.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffer` (int): The local buffer address
- `peer_buffer_address` (int): The remote buffer address
- `length` (int): The number of bytes to transfer
- `transport_hint` (str, optional): TENT-only per-request transport pin. See the note above. Default `""` (policy-driven).

**Returns:**
- `int`: 0 on success, negative value on failure

#### transfer_sync()

```python
transfer_sync(target_hostname, buffer, peer_buffer_address, length, opcode, notify=None, transport_hint="", nic_hint="")
```

Performs a synchronous transfer operation with specified opcode and optional notification.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffer` (int): The local buffer address
- `peer_buffer_address` (int): The remote buffer address
- `length` (int): The number of bytes to transfer
- `opcode` (TransferOpcode): The transfer operation type (READ or WRITE)
- `notify` (TransferNotify, optional): Notification object to send after transfer completion
- `transport_hint` (str, optional): TENT-only per-request transport pin. See the note above. Default `""` (policy-driven).

**Returns:**
- `int`: 0 on success, negative value on failure

#### transfer_submit_write()

```python
transfer_submit_write(target_hostname, buffer, peer_buffer_address, length, transport_hint="", nic_hint="", producer_event_ptr=0)
```

Submits an asynchronous write operation and returns immediately.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffer` (int): The local buffer address
- `peer_buffer_address` (int): The remote buffer address
- `length` (int): The number of bytes to transfer
- `transport_hint` (str, optional): TENT-only per-request transport pin. See the note above. Default `""` (policy-driven).
- `nic_hint` (str, optional): Advisory local RNIC name for classic RDMA/barex. Default `""`.
- `producer_event_ptr` (int, optional): TENT-only `cudaEvent_t` handle (e.g., `event.cuda_event` after `event.record(stream)`) that the transfer must wait on before reading the source. Must stay valid and not be re-recorded until the batch reaches a terminal state. Returns `0` when unsupported by the active runtime or transport. Default `0`.

**Returns:**
- `int`: Batch ID for tracking the operation, or 0 on failure

#### transfer_check_status()

```python
transfer_check_status(batch_id)
```

Checks the status of an asynchronous transfer operation.

**Parameters:**
- `batch_id` (int): The batch ID returned from transfer_submit_write()

**Returns:**
- `int`:
  - 1: Transfer completed successfully
  - 0: Transfer still in progress
  - -1: Transfer failed
  - -2: Transfer timed out

#### transfer_write_on_cuda()

```python
transfer_write_on_cuda(target_hostname, buffer, peer_buffer_address, length, stream_ptr=0, transport_hint="", nic_hint="")
```

Performs a write operation to transfer data from local buffer to remote buffer on a given cuda stream.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffer` (int): The local buffer address
- `peer_buffer_address` (int): The remote buffer address
- `length` (int): The number of bytes to transfer
- `stream_ptr` (int): The integer representation of a CUDA stream pointer (`cudaStream_t`). For example, from a PyTorch stream, this can be obtained via `stream.cuda_stream`.
- `transport_hint` (str, optional): TENT-only per-request transport pin. See the note at the top of this section. Default `""` (policy-driven).

**Returns:**
- `None`: The function returns immediately after successfully scheduling the transfer callback.

**Raises:**
- `RuntimeError`: If the segment cannot be opened or if the `cudaLaunchHostFunc` call fails.

**Warning:**
- `Unrecoverable Error`: If an error occurs during the asynchronous execution inside the CUDA callback, the process will terminate immediately via _exit(1).

#### transfer_read_on_cuda()

```python
transfer_read_on_cuda(target_hostname, buffer, peer_buffer_address, length, stream_ptr=0, transport_hint="", nic_hint="")
```

Performs a read operation to transfer data from remote buffer to local buffer on a given cuda stream.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffer` (int): The local buffer address
- `peer_buffer_address` (int): The remote buffer address
- `length` (int): The number of bytes to transfer
- `stream_ptr` (int): The integer representation of a CUDA stream pointer (`cudaStream_t`). For example, from a PyTorch stream, this can be obtained via `stream.cuda_stream`.
- `transport_hint` (str, optional): TENT-only per-request transport pin. See the note at the top of this section. Default `""` (policy-driven).

**Returns:**
- `None`: The function returns immediately after successfully scheduling the transfer callback.

**Raises:**
- `RuntimeError`: If the segment cannot be opened or if the `cudaLaunchHostFunc` call fails.

**Warning:**
- `Unrecoverable Error`: If an error occurs during the asynchronous execution inside the CUDA callback, the process will terminate immediately via _exit(1).

### Batch Data Transfer Operations

**Note:** In a few inference engines and benchmarks, accuracy may be affected when using batch transfer APIs. This issue has been found only in multi-node NVLink transfers.

#### batch_transfer_sync_write()

```python
batch_transfer_sync_write(target_hostname, buffers, peer_buffer_addresses, lengths, transport_hint="", nic_hint="")
```

Performs a batch synchronous write operation to transfer multiple data chunks from local buffers to remote buffers.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).

**Returns:**
- `int`: 0 on success, negative value on failure

#### batch_transfer_sync_read()

```python
batch_transfer_sync_read(target_hostname, buffers, peer_buffer_addresses, lengths, transport_hint="", nic_hint="")
```

Performs a batch synchronous read operation to transfer multiple data chunks from remote buffers to local buffers.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).

**Returns:**
- `int`: 0 on success, negative value on failure

#### scatter_transfer_sync_write_with_ticket() / scatter_transfer_sync_read_with_ticket()

```python
scatter_transfer_sync_write_with_ticket(
    endpoint,
    local_base_addresses,
    local_capacities,
    remote_base_addresses,
    remote_capacities,
    local_offsets,
    remote_offsets,
    lengths,
)
```

Transfers multiple offset ranges while preserving their backing-allocation
bounds. The write form copies local ranges to remote ranges; the read form
copies remote ranges into local ranges.

**Parameters:**
- `endpoint` (str): The remote Transfer Engine segment.
- `local_base_addresses` / `remote_base_addresses` (List[int]): Base addresses for each allocation pair.
- `local_capacities` / `remote_capacities` (List[int]): Registered allocation sizes.
- `local_offsets` / `remote_offsets` (List[List[int]]): Per-allocation fragment offsets.
- `lengths` (List[List[int]]): Per-allocation fragment lengths.

All outer lists have the same length. For each allocation pair, the local
offset, remote offset, and length lists also have the same length. Every
fragment must fit within both declared capacities.

**Returns:**
- `ScatterTransferTicket`: A drainable completion handle for the native scatter operation.

#### submit_scatter_write() / submit_scatter_read()

These methods accept the same arguments as
`scatter_transfer_sync_write_with_ticket()` and
`scatter_transfer_sync_read_with_ticket()`. They submit the operation and
return its `ScatterTransferTicket` without waiting for completion, allowing
multiple operations to overlap.

Keep both allocations and their registrations alive until the ticket reports
`COMPLETED` or `FAILED_DRAINED`. Call `ticket.drain(timeout_ms)` to wait for a
terminal result. `COMPLETION_UNKNOWN` retains the lifetime requirement and
allows another drain attempt. A failed drain is not permission to release
the buffers while completion remains unknown.

Keep the ticket itself alive and explicitly drain it to a terminal status.
Dropping the last reference to an unfinished ticket invokes the native
destructor, which waits for physical completion with the Python GIL held and
can block other Python threads. Destruction is not a bounded cancellation
mechanism; retain tickets with unknown completion for explicit recovery.

#### batch_transfer_sync()

```python
batch_transfer_sync(target_hostname, buffers, peer_buffer_addresses, lengths, opcode, notify=None, transport_hint="", nic_hint="")
```

Performs a batch synchronous transfer operation with specified opcode and optional notification.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `opcode` (TransferOpcode): The transfer operation type (READ or WRITE)
- `notify` (TransferNotify, optional): Notification object to send after transfer completion
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).

**Returns:**
- `int`: 0 on success, negative value on failure

#### batch_transfer_async_write()

```python
batch_transfer_async_write(target_hostname, buffers, peer_buffer_addresses, lengths, transport_hint="", nic_hint="", producer_event_ptr=0)
```

Submits a batch asynchronous write operation and returns immediately.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).
- `nic_hint` (str, optional): Advisory local RNIC name for classic RDMA/barex. Default `""`.
- `producer_event_ptr` (int, optional): TENT-only `cudaEvent_t` handle (e.g., `event.cuda_event` after `event.record(stream)`) that the transfer must wait on before reading the source. Must stay valid and not be re-recorded until the batch reaches a terminal state. Returns `0` when unsupported by the active runtime or transport. Default `0`.

**Returns:**
- `int`: Batch ID for tracking the operation, or 0 on failure

#### batch_transfer_async_read()

```python
batch_transfer_async_read(target_hostname, buffers, peer_buffer_addresses, lengths, transport_hint="", nic_hint="", producer_event_ptr=0)
```

Submits a batch asynchronous read operation and returns immediately.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).
- `nic_hint` (str, optional): Advisory local RNIC name for classic RDMA/barex. Default `""`.
- `producer_event_ptr` (int, optional): TENT-only `cudaEvent_t` handle that the transfer must wait on before accessing the buffer. Must stay valid and not be re-recorded until the batch reaches a terminal state. Returns `0` when unsupported. Default `0`.

**Returns:**
- `int`: Batch ID for tracking the operation, or 0 on failure

#### batch_transfer_async()

```python
batch_transfer_async(target_hostname, buffers, peer_buffer_addresses, lengths, opcode, transport_hint="", nic_hint="", enable_completion_notification=False, producer_event_ptr=0)
```

Submits a batch asynchronous transfer operation with specified opcode and returns immediately.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `opcode` (TransferOpcode): The transfer operation type (READ or WRITE)
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).
- `nic_hint` (str, optional): Preferred local RNIC name hint. Default `""`.
- `enable_completion_notification` (bool, optional): Opt into batch completion notification (`CompletionNotificationFallback` is raised when unsupported). Default `False`.
- `producer_event_ptr` (int, optional): TENT-only `cudaEvent_t` handle that the transfer must wait on before accessing the buffer. Must stay valid and not be re-recorded until the batch reaches a terminal state. Returns `0` when unsupported. Default `0`.

**Returns:**
- `int`: Batch ID for tracking the operation, or 0 on failure

#### wait_batch_on_stream()

```python
wait_batch_on_stream(batch_id, stream_ptr)
```

Seals `batch_id` and enqueues GPU-side completion waits on the non-default CUDA stream `stream_ptr` so subsequent GPU work on that stream executes after all submitted tasks in the batch finish (TENT only, supported on MNNVL and NVLink transports).

Ordering does not reclaim the batch handle: callers must still poll (`transfer_check_status` / `get_batch_transfer_status`) or release (`free_batch_id`) the batch separately.

**Parameters:**
- `batch_id` (int): Batch ID returned from an async submission method
- `stream_ptr` (int): Non-zero, non-default CUDA stream pointer (`cudaStream_t`, e.g., `stream.cuda_stream`)

**Returns:**
- `int`: `0` on success, or a negative error code on failure (`-1` invalid argument / default stream / already sealed, `-303` unsupported runtime, transport, or capturing stream, `-202` transport/runtime error)

#### get_batch_transfer_status()

```python
get_batch_transfer_status(batch_ids)
```

Waits for multiple batch asynchronous transfer operations to complete.

**Parameters:**
- `batch_ids` (List[int]): List of batch IDs returned from batch async transfer operations

**Returns:**
- `int`: 0 if all transfers completed successfully, -1 if any transfer failed or timed out

#### batch_transfer_write_on_cuda()

```python
batch_transfer_write_on_cuda(target_hostname, buffers, peer_buffer_addresses, lengths, stream_ptr=0, transport_hint="", nic_hint="")
```

Performs a batch write operation to transfer multiple data chunks from local buffers to remote buffers on a given cuda stream.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `stream_ptr` (int): The integer representation of a CUDA stream pointer (`cudaStream_t`). For example, from a PyTorch stream, this can be obtained via `stream.cuda_stream`.
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).

**Returns:**
- `None`: The function returns immediately after successfully scheduling the transfer callback.

**Raises:**
- `RuntimeError`: If the segment cannot be opened or if the `cudaLaunchHostFunc` call fails.

**Warning:**
- `Unrecoverable Error`: If an error occurs during the asynchronous execution inside the CUDA callback, the process will terminate immediately via _exit(1).

#### batch_transfer_read_on_cuda()

```python
batch_transfer_read_on_cuda(target_hostname, buffers, peer_buffer_addresses, lengths, stream_ptr=0, transport_hint="", nic_hint="")
```

Performs a batch read operation to transfer multiple data chunks from remote buffers to local buffers on a given cuda stream.

**Parameters:**
- `target_hostname` (str): The hostname of the target server
- `buffers` (List[int]): List of local buffer addresses
- `peer_buffer_addresses` (List[int]): List of remote buffer addresses
- `lengths` (List[int]): List of byte lengths for each transfer
- `stream_ptr` (int): The integer representation of a CUDA stream pointer (`cudaStream_t`). For example, from a PyTorch stream, this can be obtained via `stream.cuda_stream`.
- `transport_hint` (str, optional): TENT-only per-batch transport pin. Default `""` (policy-driven).

**Returns:**
- `None`: The function returns immediately after successfully scheduling the transfer callback.

**Raises:**
- `RuntimeError`: If the segment cannot be opened or if the `cudaLaunchHostFunc` call fails.

### Buffer I/O Operations

#### write_bytes_to_buffer()

```python
write_bytes_to_buffer(dest_address, src_ptr, length)
```

Writes bytes from a Python bytes object to a buffer at the specified address.

**Parameters:**
- `dest_address` (int): The destination buffer address
- `src_ptr` (bytes): The source bytes to write
- `length` (int): The number of bytes to write

**Returns:**
- `int`: 0 on success, negative value on failure

#### read_bytes_from_buffer()

```python
read_bytes_from_buffer(source_address, length)
```

Reads bytes from a buffer at the specified address and returns them as a Python bytes object.

**Parameters:**
- `source_address` (int): The source buffer address
- `length` (int): The number of bytes to read

**Returns:**
- `bytes`: The bytes read from the buffer

### Memory Registration

#### enable_memory_registration_reuse()

Enables {ref}`registration reuse <memory-registration-reuse>` on a classic
engine. Call before sharing the engine with Store, not concurrently with
memory registration.
Returns `0` on success, a negative error code otherwise.

#### register_memory()

```python
register_memory(buffer_addr, capacity, location="*", remote_accessible=True)
```

Registers a memory region for RDMA access (experimental feature).

**Parameters:**
- `buffer_addr` (int): The memory address to register
- `capacity` (int): The size of the memory region in bytes
- `location` (str, optional): Memory location hint for NIC affinity (e.g., `"cpu:0"`, `"cuda:0"`, or `"*"`). Default `"*"`.
- `remote_accessible` (bool, optional): Whether remote peers may access the region. Default `True`.

**Returns:**
- `int`: 0 on success, negative value on failure

#### unregister_memory()

```python
unregister_memory(buffer_addr)
```

Unregisters a previously registered memory region.

**Parameters:**
- `buffer_addr` (int): The memory address to unregister

**Returns:**
- `int`: 0 on success, negative value on failure

#### batch_register_memory()

```python
batch_register_memory(buffer_addresses, capacities, location="*")
```

Registers multiple memory regions for RDMA access in a single batch operation.

**Parameters:**
- `buffer_addresses` (List[int]): List of memory addresses to register
- `capacities` (List[int]): List of sizes in bytes for each memory region
- `location` (str, optional): Memory location hint for NIC affinity. Default `"*"`.

**Returns:**
- `int`: 0 on success, negative value on failure

#### batch_unregister_memory()

```python
batch_unregister_memory(buffer_addresses)
```

Unregisters multiple previously registered memory regions in a single batch operation.

**Parameters:**
- `buffer_addresses` (List[int]): List of memory addresses to unregister

**Returns:**
- `int`: 0 on success, negative value on failure

### Ascend Direct Peers

#### disconnect_all_peers()

```python
disconnect_all_peers()
```

Disconnects every peer recorded by the Ascend Direct transport. The call
waits until transfers that have already started finish, including
synchronous transfers, asynchronous transfers that are still being
polled, and same-host device copies that have already been submitted.
A transfer submitted while the disconnect is in progress fails
instead of starting, and the process keeps running. After the call
returns, new transfers can connect to peers again.

This method is available only when Mooncake is built with Ascend Direct
transport. It returns -1 when the engine is not initialized, the Ascend
transport is not installed, or the build does not include that transport.

A peer that is already disconnected is removed and counts as success. If
disconnecting any other peer fails, that peer stays recorded and the call
returns -1. An empty peer table returns 0.

**Returns:**
- `int`: 0 when every recorded peer is removed, -1 on failure.

### Topology and Notification

#### get_local_topology()

```python
get_local_topology(device_name=None)
```

Gets the local network topology information as a JSON string.

**Parameters:**
- `device_name` (str, optional): Comma-separated list of device names to filter, or None for all devices

**Returns:**
- `str`: JSON string representing the local network topology

#### get_notifies()

```python
get_notifies()
```

Gets the list of pending transfer notifications received from other nodes.

**Returns:**
- `List[TransferNotify]`: List of notification objects containing name and message

#### refresh_session()

```python
refresh_session(peer_server_name)
```

Refreshes one already-cached remote segment on the classic Transfer Engine.
Returns 0 when fetched metadata is accepted, including an unchanged descriptor.
Returns non-zero for an empty or uncached peer, unavailable metadata, rejected
metadata versions, or an unsupported backend (TENT/TEV1).

This call does not unregister local memory or rebuild RDMA queue pairs. Existing
transfers retain their shared descriptor references. RPC locations are
invalidated by the existing refresh path when an accepted descriptor changes
or advances its version. Success does not prove data-plane health; verify a
real transfer before restoring traffic. Existing metadata timeouts apply.
The C++ `syncSegmentCache` and C `openSegmentNoCache` contracts are unchanged.

#### send_probe()

```python
send_probe(peer_server_name)
```

Sends a lightweight JSON-RPC probe to a peer to verify reachability. Used to
test whether a previously-unreachable peer has recovered (e.g. SGLang's
`MooncakeKVManager` uses this to clear entries from its `failed_sessions`
blacklist).

**Parameters:**
- `peer_server_name` (str): Peer hostname in `host:port` form, as registered
  with the metadata server.

**Returns:**
- `int`: 0 on success, non-zero on failure (peer unknown, unreachable, or
  RPC error).

## Environment Variables

The Transfer Engine respects the following environment variables:

- `MC_TRANSFER_TIMEOUT`: Sets the transfer timeout in seconds (default: 30)
- `MC_LEGACY_RPC_PORT_BINDING`: Enables legacy RPC port binding behavior
- `MC_TCP_BIND_ADDRESS`: Specifies the TCP bind address
- `MC_RDMA_BIND_ADDRESS`: Specifies the RDMA bind address for NIC path construction in dual-NIC environments. When set, RDMA NIC paths use this address while TCP handshake uses the address from `local_hostname`. This is useful when TCP and RDMA traffic use separate network interfaces (e.g., `eth0` for TCP and `rdma-net1` for RDMA).
- `MC_CUSTOM_TOPO_JSON`: Path to custom topology JSON file (classic NIC priority matrix, or under TENT also native `nics`/`mems` JSON). Honored by classic Transfer Engine and by TENT when `MC_USE_TENT=1` (maps to `topology/custom_json_path`). For TENT, prefer inlining `topology/priority_matrix` in `MC_TENT_CONF` when possible; see the {ref}`TENT C++ API <custom-nic-priority-matrix>`. In classic Transfer Engine, a non-empty `device_name` keeps only the listed devices from this JSON, and initialization fails if none of them is listed.
- `MC_TE_FILTERS`: Optional comma-separated whitelist of IB device names (e.g. `mlx5_0,mlx5_2`). Honored by both classic Transfer Engine and TENT (maps to `topology/rdma_whitelist`). When unset, all available devices are discovered.
- `MC_TE_METRIC`: Enables metrics reporting (set to "1", "true", "yes", or "on"). **Note:** Not supported when using Transfer Engine TENT.
- `MC_TE_METRIC_INTERVAL_SECONDS`: Sets metrics reporting interval in seconds

## Usage Examples

### Basic Setup and Data Transfer

```python
import numpy as np
from mooncake.engine import TransferEngine
import os

# Create transfer engine instance
engine = TransferEngine()

# Initialize with basic configuration
engine.initialize(
    "127.0.0.1:12345", # local hostname
    "127.0.0.1:2379", # metadata server
    "rdma", # transport protocol
    "" # device name
)

# Allocate and initialize client buffer (1MB)
client_buffer = np.ones(1024 * 1024, dtype=np.uint8)  # Fill with ones
buffer_data = client_buffer.ctypes.data
buffer_data_len = client_buffer.nbytes

# Prepare data and copy it into the registered buffer
data = b"Hello, Transfer Engine!"
data_len = len(data)
client_buffer[:data_len] = np.frombuffer(data, dtype=np.uint8)

engine.register_memory(buffer_data, buffer_data_len)

# Get Remote Addr from ZMQ or upper-layer inference framework
remote_addr = REMOTE_ADDR

# Transfer data to remote node
ret = engine.transfer_sync_write(
    "127.0.0.1:12346", # target hostname
    buffer_data, # registered buffer address
    remote_addr, # peer buffer address
    data_len # length
)

if ret == 0:
    print("Data transfer completed successfully")
else:
    print(f"Data transfer failed with code {ret}")

engine.unregister_memory(buffer_data)
```

### Asynchronous Transfer

```python
# Submit asynchronous write
batch_id = engine.transfer_submit_write(
    "127.0.0.1:12346", # target hostname
    local_addr, # buffer
    remote_addr, # peer buffer address
    data_len # length
)

if batch_id == 0:
    print("Failed to submit transfer")
else:
    # Poll for completion
    while True:
        status = engine.transfer_check_status(batch_id)
        if status == 1:
            print("Transfer completed successfully")
            break
        elif status == -1:
            print("Transfer failed")
            break
        elif status == -2:
            print("Transfer timed out")
            break
        # Transfer still in progress, continue polling
        import time
        time.sleep(0.001)  # Small delay to avoid busy waiting
```

### Managed Buffer Allocation

```python
# Allocate managed buffer
buffer_size = 1024 * 1024  # 1MB
buffer_addr = engine.allocate_managed_buffer(buffer_size)

if buffer_addr == 0:
    print("Failed to allocate buffer")
else:
    # Use the buffer
    test_data = b"Test data for managed buffer"
    engine.write_bytes_to_buffer(buffer_addr, test_data, len(test_data))

    # Read back
    read_data = engine.read_bytes_from_buffer(buffer_addr, len(test_data))
    print(f"Read data: {read_data}")

    # Free the buffer when done
    engine.free_managed_buffer(buffer_addr, buffer_size)
```

### Batch Transfer Operations

```python
import numpy as np
from mooncake.engine import TransferEngine, TransferOpcode

# Prepare multiple buffers
num_chunks = 4
chunk_size = 256 * 1024  # 256KB each

# Create local buffers
local_buffers = [np.ones(chunk_size, dtype=np.uint8) for _ in range(num_chunks)]
local_addrs = [buf.ctypes.data for buf in local_buffers]
lengths = [chunk_size] * num_chunks

# Register all buffers in batch
engine.batch_register_memory(local_addrs, lengths)

# Assume remote_addrs are obtained from the remote node
remote_addrs = [...]  # List of remote buffer addresses

# Synchronous batch write
ret = engine.batch_transfer_sync_write(
    "target_host:port",
    local_addrs,
    remote_addrs,
    lengths
)
if ret == 0:
    print("Batch transfer completed successfully")

# Cleanup
engine.batch_unregister_memory(local_addrs)
```

### Transfer with Notification

```python
from mooncake.engine import TransferEngine, TransferOpcode, TransferNotify

# Create a notification
notify = TransferNotify("transfer_complete", "chunk_1_done")

# Transfer with notification - the receiver will get this notification
ret = engine.transfer_sync(
    "target_host:port",
    local_addr,
    remote_addr,
    length,
    TransferOpcode.Write,
    notify
)

# On the receiving side, get notifications
notifications = engine.get_notifies()
for n in notifications:
    print(f"Received notification: name={n.name}, msg={n.msg}")
```

## Error Handling

All methods return integer status codes:
- `0`: Success
- Negative values: Error codes indicating various failure conditions

Common error scenarios:
- Network connectivity issues
- Invalid buffer addresses
- Memory allocation failures
- Transfer timeouts
- Metadata server connection problems

## Performance Considerations

1. **Buffer Reuse**: Reuse allocated buffers when possible to avoid frequent allocation/deallocation overhead
2. **Batch Operations**: Use batch transfer APIs (`batch_transfer_sync_write()`, `batch_transfer_async_write()`, etc.) for better throughput when transferring multiple chunks to the same target
3. **Batch Memory Registration**: Use `batch_register_memory()` and `batch_unregister_memory()` when working with multiple buffers to reduce overhead
4. **Asynchronous Transfers**: Use asynchronous APIs (`transfer_submit_write()`, `batch_transfer_async_*()`) with `transfer_check_status()` or `get_batch_transfer_status()` to overlap computation with data transfer
5. **Memory Alignment**: Ensure buffers are properly aligned for optimal RDMA performance
6. **Timeout Configuration**: Adjust `MC_TRANSFER_TIMEOUT` based on your network characteristics and data sizes

## Thread Safety

The Transfer Engine Python API is thread-safe for most operations. However, it's recommended to:
- Use separate TransferEngine instances for different threads when possible
- Avoid concurrent modifications to the same buffer addresses
- Use proper synchronization when sharing buffer addresses between threads

## Troubleshooting

1. **Initialization Failures**: Check metadata server connectivity and network configuration
2. **Transfer Failures**: Verify target hostname is correct and network connectivity is established
3. **Memory Issues**: Ensure sufficient system memory and proper buffer alignment
4. **Performance Issues**: Check RDMA device configuration and network topology

## Compile-time Feature Support Attributes

The `mooncake.engine` module provides boolean attributes that indicate whether specific features were enabled during compilation:

### Module Attributes

- `engine.SUPPORT_CUDA`: Whether CUDA support is enabled
- `engine.SUPPORT_EFA`: Whether EFA (Elastic Fabric Adapter) support is enabled
- `engine.SUPPORT_HIP`: Whether HIP (Heterogeneous-compute Interface for Portability) support is enabled
- `engine.SUPPORT_MNNVL`: Whether MNNVL transport protocol support is enabled
- `engine.SUPPORT_MUSA`: Whether the Moore Threads MUSA GPU IPC transport is enabled
- `engine.SUPPORT_INTRA_NVLINK`: Whether intra-node NVLink support is enabled

### Usage Example

```python
from mooncake import engine

# Check if CUDA is supported
if engine.SUPPORT_CUDA:
    print("CUDA support is available")

# Check all features
print(f"CUDA: {engine.SUPPORT_CUDA}")
print(f"EFA: {engine.SUPPORT_EFA}")
print(f"HIP: {engine.SUPPORT_HIP}")
print(f"MNNVL: {engine.SUPPORT_MNNVL}")
print(f"MUSA: {engine.SUPPORT_MUSA}")
print(f"Intra-NVLink: {engine.SUPPORT_INTRA_NVLINK}")
```
