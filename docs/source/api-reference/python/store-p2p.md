# Store-P2P Python API

Mooncake selects the Store backend for the current process the first time
you import `mooncake.store`. To use Store-P2P, install a wheel built with
`WITH_STORE_P2P=ON` and set the following environment variable before
starting Python.

```bash
export MOONCAKE_STORE_BACKEND=p2p
```

If the extension is missing, the import raises `ImportError`.
`P2PHANDSHAKE` configures metadata exchange for the Transfer Engine (TE).
It has no effect on Store backend selection. See [Mooncake Store Python API](mooncake-store.md)
for the shared entry point and the default centralized backend.

## What the Python Layer Provides

- `MooncakeDistributedStore` supports Real and Dummy modes. Both offer
  single-key and batch I/O, existence checks, size queries, and deletion.
- `P2PReadRouteConfig` and `P2PWriteRouteConfig` set the routing policy for
  an individual call. `P2PClientSelectionStrategy` controls how the Master
  selects candidates for writes. `P2PRouteDescriptor` describes a replica
  location returned by a query.
- `BufferHandle` gives the application direct access to a Real Client's read
  result. `MooncakeHostMemAllocator` allocates shared host memory that the
  client can register.
- Real Clients also support multi-buffer I/O, PyTorch tensors, sharding
  for tensor parallelism (TP), and safetensors files.
- `mooncake.async_store.MooncakeDistributedStoreAsync` lets you call
  synchronous methods asynchronously.

## Execution Modes

### Real mode

Call `store.setup(config)` to embed a Real Client in the Python process when
the application needs to join the cluster directly, manage local storage,
or use the tensor APIs. The Real Client manages the local index and storage
pools. It registers with the Master, sends heartbeats, and exchanges data
with other nodes when online.

`setup(config)` takes a Python dictionary and raises `TypeError` for other
input types. Specify `local_hostname` and `metadata_server`. Supply a tier
configuration with a nonempty `tiers` array in `tiered_backend_config`.
`setup()` converts nested dictionaries and lists to JSON strings. The
values of `tiered_backend_config` and `runtime_config` can also be paths
to JSON files. Setup returns `0` on success and a nonzero code on failure.

You can also call either overload of `setup_p2p_real_client()` directly.

- `setup_p2p_real_client(config)` converts each dictionary key and value
  to a string. Encode nested configuration values with `json.dumps()`
  first, or pass a configuration file path.
- `setup_p2p_real_client(local_hostname, metadata_server, tiered_backend_config_json, local_buffer_size, protocol, rdma_devices, master_server_addr, ...)`
  requires the first seven arguments. To reuse an initialized external TE,
  pass `engine=owner.get_engine()` and keep `owner` alive until the Store
  closes. If you omit `engine` or pass `None`, the Store creates its own TE.

Some parameter names and defaults differ between the two forms.

- For tier configuration, use `tiered_backend_config_json` in the explicit
  argument list and `tiered_backend_config` in the dictionary.
- The RPC thread count defaults to 16 for the explicit argument
  `client_rpc_thread_num` and 2 for the dictionary key `rpc_thread_num`.
- Set the route cache capacity in bytes with the explicit argument
  `route_cache_max_memory` or the dictionary key `route_cache_max_memory_bytes`.

See the [Store-P2P Configuration Reference](../../deployment/store-p2p/configuration.md) for the remaining options.

### Dummy mode

Multiple application processes on the same host can use `setup_dummy()`
to connect to a standalone `mooncake_p2p_client` process and share its
local storage and transfer resources. A Real Client created in Python
with `setup()` does not start the RPC service that accepts Dummy Clients.

```python
store.setup_dummy(
    mem_pool_size, local_buffer_size, server_address, dummy_heartbeat_rpc_port=0
)
```

- Set `server_address` to the Real Client's Dummy service endpoint on the
  same host. Use the `--port` value of `mooncake_p2p_client`, which defaults
  to `50052`. The Master and peer RPC services use separate ports.
- Set `local_buffer_size` to a positive number of bytes for ordinary byte
  reads and writes. During setup, the Dummy Client allocates this shared
  memory and registers it with the Real Client. The `mem_pool_size`
  argument is required, but the current implementation does not use it to
  preallocate memory. You can pass `0`.
- With `dummy_heartbeat_rpc_port=0`, heartbeats share the request port.
  If the Real Client uses a dedicated port for Dummy heartbeats, configure
  the same port on both sides.

`setup_dummy()` returns `0` on success and `-1` if the client fails to
connect to the service or register its local shared memory.

In Dummy mode, `get()` and `get_batch()` copy the RPC response data into
Python `bytes`. Use registered shared memory for direct I/O with application
buffers. Dummy Clients do not support `BufferHandle`, multi-buffer I/O,
writes with a separate metadata buffer, or tensor operations.

## Basic Real-Mode Example

This Real Client starts in `LOCAL_ONLY` mode and reads and writes objects
in local DRAM without connecting to a Master. Setting `client_rpc_port=0`
lets the system choose an available port.

```python
from mooncake.store import MooncakeDistributedStore

config = {
    "local_hostname": "127.0.0.1",
    "metadata_server": "P2PHANDSHAKE",
    "client_rpc_port": 0,
    "start_local_only": True,
    "enable_http_server": False,
    "enable_metric_collection": False,
    "tiered_backend_config": {
        "tiers": [{"type": "DRAM", "capacity": 64 << 20, "priority": 100}]
    },
}

store = MooncakeDistributedStore()
try:
    rc = store.setup(config)
    if rc != 0:
        raise RuntimeError(f"setup failed: {rc}")
    rc = store.put("hello", b"world")
    if rc != 0:
        raise RuntimeError(f"put failed: {rc}")
    print(store.get_service_state(), store.get("hello"))
finally:
    rc = store.close()
    if rc != 0:
        raise RuntimeError(f"close failed: {rc}")
```

When joining a cluster, `setup()` can succeed even if the client is in
degraded mode. Before accessing other nodes, check the local Real Client's
state with `get_service_state()`. This method works with HTTP disabled.

- `ONLINE` means the client has joined the cluster and can access other nodes.
- `LOCAL_ONLY` limits the client to local operations. In `DEGRADED` mode,
  the client serves local requests while trying to reconnect in the
  background. In either state, a key that is missing locally may still
  exist elsewhere in the cluster.

On a Real Client, `get_hostname()` returns the local TE endpoint in
`host:port` form. On an uninitialized or closed Store or a Dummy Client,
both `get_service_state()` and `get_hostname()` return an empty string.

Call `close()` when you are done. It returns `0` on success. To reuse the
same Python object, initialize it again. Closing a Dummy Client stops its
heartbeats and asks the Real Client to unmap that Dummy Client's shared
memory. The Real Client can continue serving other processes.

(store-p2p-routed-writes)=
## Routed Writes

To write a new object to another node, first join the cluster with a Real
Client. This example reuses `config` from the previous section. Replace the
local and Master addresses with those from your deployment. The cluster
needs at least one other eligible node with enough free space for the object.

```python
from uuid import uuid4
from mooncake.store import MooncakeDistributedStore, P2PWriteRouteConfig

cluster_config = dict(
    config,
    local_hostname="192.0.2.10",
    master_server_addr="192.0.2.1:50051",
    start_local_only=False,
)
policy = P2PWriteRouteConfig()
policy.remote_weight = 1.0
policy.local_write_waterline = 0.0

store = MooncakeDistributedStore()
try:
    rc = store.setup(cluster_config)
    if rc != 0:
        raise RuntimeError(f"setup failed: {rc}")
    state = store.get_service_state()
    if state != "ONLINE":
        raise RuntimeError(f"remote writes require ONLINE, got {state}")
    key = f"example/{uuid4().hex}"
    rc = store.put(key, b"payload", config=policy)
    if rc != 0:
        raise RuntimeError(f"remote put failed: {rc}")
finally:
    rc = store.close()
    if rc != 0:
        raise RuntimeError(f"close failed: {rc}")
```

This policy restricts an online client to remote candidates for this call.
If the client enters `LOCAL_ONLY` or `DEGRADED` mode, it handles writes
locally. By default, the storage node publishes the replica location
asynchronously. A write can succeed before other nodes can look up the route.

## Basic Dummy-Mode Example

Start a Real Client that serves Dummy Clients on the same host. This
example assumes the service listens on `127.0.0.1:50052` and accepts
heartbeats on the same port.

```python
from uuid import uuid4
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
try:
    rc = store.setup_dummy(0, 16 << 20, "127.0.0.1:50052")
    if rc != 0:
        raise RuntimeError(f"setup_dummy failed: {rc}")
    key = f"example/{uuid4().hex}"
    rc = store.put(key, b"shared", config=None)
    if rc != 0:
        raise RuntimeError(f"put failed: {rc}")
    print(store.get_batch([key, key + "/missing", key]))
    rc = store.remove(key)
    if rc != 0:
        raise RuntimeError(f"remove failed: {rc}")
finally:
    rc = store.close()
    if rc != 0:
        raise RuntimeError(f"close failed: {rc}")
```

`get_batch()` returns one result per input position. If the first and third
lookups succeed and the second misses, the result is
`[b"shared", b"", b"shared"]`.

## Host Allocator and Huge Pages

`MooncakeHostMemAllocator()` allocates shared host memory that both Real and
Dummy Clients can register. Pass a positive byte count to `alloc(size)`.
It returns the base address as an integer and can raise an exception if
allocation fails. `free(ptr)` releases the entire allocation and returns `0`
on success. Dropping the allocator object does not free its buffers.

The allocator uses ordinary pages by default. To use HugeTLB pages, reserve
pages of the desired size on the host and set `MC_STORE_USE_HUGEPAGE` and
`MC_STORE_HUGEPAGE_SIZE` before the first shared memory allocation. The
P2P allocator constructor takes no huge page arguments.

`mooncake.store.bind_to_numa_node(node)` sets the current thread's CPU
affinity and preferred NUMA node for subsequent memory allocations.
Allocations can fall back to other nodes. The function returns `None`
and logs a warning if it cannot bind the thread.

### Registering buffers

Call `register_buffer(buffer_ptr, size)` to register memory and
`unregister_buffer(buffer_ptr)` to unregister it. Both return `0` on
success. The caller remains responsible for freeing the memory after
unregistration.

- With KVCS disabled, a Real Client can register a caller-owned host
  buffer such as one allocated by `ctypes.create_string_buffer()`.
  With KVCS enabled, use a live shared memory allocation from
  `MooncakeHostMemAllocator`. Keep the allocation alive until you
  unregister the buffer.
- For a Dummy Client, allocate shared memory with `alloc(size)` on a
  `MooncakeHostMemAllocator` instance or with `store.alloc_from_mem_pool(size)`.
  Register the base address and the full requested length. If the allocator
  rounds up the mapping to a huge page boundary, registration also
  accepts the full mapped length. I/O must stay within the requested
  range. After registration, you can use addresses at offsets within
  that range. Always unregister the base address.
- `alloc_from_mem_pool()` returns `0` on allocation failure in Dummy mode
  and always returns `0` in Real mode. Use `MooncakeHostMemAllocator` to
  manage allocation and release explicitly.

The following function reads a key through an initialized Real Client.
`get_into()` takes the destination capacity and returns the number of bytes
written. The function copies only those bytes before unregistering and
freeing the buffer.

```python
import ctypes
from mooncake.store import MooncakeHostMemAllocator


def read_bytes(store, key, capacity):
    allocator = MooncakeHostMemAllocator()
    ptr = allocator.alloc(capacity)
    rc = store.register_buffer(ptr, capacity)
    if rc != 0:
        free_rc = allocator.free(ptr)
        raise RuntimeError(f"register_buffer failed: {rc}, free: {free_rc}")
    try:
        n = store.get_into(key, ptr, capacity)
        if n < 0:
            raise RuntimeError(f"get_into failed: {n}")
        return ctypes.string_at(ptr, n)
    finally:
        rc = store.unregister_buffer(ptr)
        if rc != 0:
            raise RuntimeError(f"unregister_buffer failed: {rc}")
        rc = allocator.free(ptr)
        if rc != 0:
            raise RuntimeError(f"free failed: {rc}")
```

**Buffer lifetime after a Dummy Client timeout.** If a call to `put_from()`,
`get_into()`, or either batch variant times out, the Real Client may still
be reading or writing shared memory through TE. An RPC timeout only means
the caller did not receive a result in time. Keep the buffer allocated
and registered until you can confirm that the transfer has finished.
Do not reuse, modify, or free it in the meantime. The Python API provides
no way to cancel that TE transfer.

### Reading with BufferHandle

A Real Client can return a `BufferHandle` directly when you only need to
inspect the result. The application can skip allocating and registering
a destination buffer. In this snippet, `store` is an initialized Real
Client and `key` identifies the object to read.

```python
handle = store.get_buffer(key)
if handle is not None:
    with memoryview(handle) as view:
        print(len(handle), view[:16].tobytes())
```

`handle.ptr()` returns the address. Both `handle.size()` and `len(handle)`
return the size in bytes. Keep the handle alive while using the raw
address. Use `bytes(handle)` for an independent copy. An existing handle
retains the read result after `store.close()`.

## Supported Operations

Call these methods on an initialized `MooncakeDistributedStore` instance.
A `key` is a string and `keys` is a list of strings. Lengths and capacities
are in bytes. Where available, the optional `config` argument defaults to
`None`. Reads accept a `P2PReadRouteConfig` and writes accept a
`P2PWriteRouteConfig`.

### Basic I/O

- `put(key, value, config=None)` writes one object and returns `0` on
  success. The `value` can be `bytes`, a `bytearray`, or another C-contiguous
  buffer. For a typed array, the method writes all bytes in the array.
  A nonempty, noncontiguous view raises `ValueError`.
- `put_parts(key, *parts, config=None)` concatenates the parts in order
  into one object and returns `0` on success. Each part must be a
  one-dimensional contiguous buffer with one-byte elements. Pass `config`
  by keyword.
- `get(key, config=None)` returns `bytes`. A miss, an uninitialized client,
  or a read failure can all produce `b""`.
- `put_batch(keys, values, config=None)` takes equally sized lists of keys
  and values and returns one status code for the batch. It returns `0` if
  all writes succeed. `get_batch(keys, config=None)` returns a list of
  `bytes` in input order, with `b""` for each unsuccessful read.
  Repeated keys retain their individual positions.
- `get_buffer(key, config=None)` and `batch_get_buffer(keys, config=None)`
  are available only on Real Clients. A miss or failure returns `None` for
  a single read or `None` at the corresponding position in a batch.
  An initialized Dummy Client returns `None` and an empty list, respectively.

### Existence, size, and replica locations

- `is_exist(key)` checks locally first. On a local miss, an online client
  queries the Master. If the Master reports a miss and KVCS is enabled,
  the client checks KVCS. The result is `1` if the key exists, `0` if the
  lookup misses, or a negative code on error. `batch_is_exist(keys)`
  returns integers in input order. Check `result == 1` explicitly because
  Python treats negative integers as true.
- `get_size(key)` returns the object size in bytes or a negative error code.
  For a tensor, the size includes metadata. If only KVCS holds the object,
  the client can determine the size of a complete multipart object.
  For a single value stored only in KVCS, `is_exist()` can return `1`
  while `get_size()` returns `-2` because the SDK reports only presence.
- `get_replica_desc(key)` returns a list of `P2PRouteDescriptor` objects,
  or an empty list on a miss or query failure. Each descriptor has five
  read-only attributes, `client_id`, `segment_id`, `ip_address`, `rpc_port`,
  and `object_size`.
- `batch_get_replica_desc(keys)` returns a dictionary mapping keys to
  descriptor lists. Repeated keys share one entry. Keys whose queries fail
  may be absent from the dictionary.

A single-key query checks the local index first. On a hit, it returns
only the descriptor for the local replica. An online client sends batch
queries directly to the Master for read routes. The results can differ
temporarily while nodes publish replica locations. In `LOCAL_ONLY` and
`DEGRADED` modes, both queries check only local storage.

### Deletion

In Dummy mode, “local” refers to the Real Client serving the request.
Multiple Dummy Clients can share that instance, so deletion affects other
processes using the same data. These operations leave any copies in the
[optional KVCS cold tier](../../design/store/store-p2p/client/data-manager.md)
intact. Use a new key when the contents change.

- When online, `remove(key, force=False)` attempts to delete replicas from
  all owners known to the Master and from the serving instance.
  `remove_local(key)` deletes the key only from the serving instance,
  across all its tiers. Both return `0` on success.
- `batch_remove(keys, force=False)` calls `remove()` for each key in input
  order and returns a list of status codes. If a key appears more than
  once, later calls may report that the key was not found.
- When online, `remove_by_regex(regex_pattern, force=False)` removes
  objects on each storage instance if any substring of the key matches
  the pattern. **An empty pattern matches every key.** Avoid concurrent
  writes to matching keys during this operation.
- When online, `remove_all(force=False)` clears all registered storage
  instances and the serving instance. `remove_all_local()` clears only
  the serving instance.

Deleting keys by regex or clearing a store returns the number of keys
removed on success. Each instance counts distinct keys, and the client
sums those counts. A key on several instances can therefore count more
than once. A failure may return a negative error code. Completed deletions
are not rolled back.
In `LOCAL_ONLY` and `DEGRADED` modes, all deletion operations affect only
local storage. Store-P2P ignores the `force` argument on these methods.

### Buffer-Oriented I/O

- `put_from(key, buffer_ptr, size, config=None)` writes `size` bytes from
  a registered buffer and returns `0` on success.
- `get_into(key, buffer_ptr, size, config=None)` uses up to `size` bytes
  of destination space and returns the actual object size in bytes.
  If the buffer is too small, the request fails without truncating the object.
- `batch_put_from(keys, buffer_ptrs, sizes, config=None)` returns a write
  status for each key. `batch_get_into(keys, buffer_ptrs, sizes, config=None)`
  returns a byte count or negative error code for each key. All three
  input lists must have the same length.
- `put_from_with_metadata(key, buffer_ptr, metadata_buffer_ptr, size, metadata_size, config=None)`
  is available only on Real Clients. It writes the metadata first, followed
  immediately by the data. It returns `0` on success. If both lengths are
  zero, it skips the write and returns `0`. Errors can be positive or
  negative, so check `rc != 0` for failure. A Dummy Client returns `-1`.

Real Clients also support multiple buffers per key.

- `batch_put_from_multi_buffers(keys, all_buffer_ptrs, all_sizes, config=None)`
  writes each key's buffers in order and returns a status for each key.
- `batch_get_into_multi_buffers(keys, all_buffer_ptrs, all_sizes, aggregate_same_segment_task=False, config=None)`
  fills each object's destination buffers in order and returns a total byte
  count or negative error code for each key. The current implementation
  ignores `aggregate_same_segment_task`.

Each outer list must have the same length as `keys`. Within each pair of
inner lists, provide a byte length for every address. For example, the
addresses `[[p0, p1], [p2]]` and capacities `[[1024, 4096], [2048]]`
provide 5120 bytes for the first object and 2048 bytes for the second.
A shape mismatch fails the entire batch. An initialized Dummy Client
returns an empty list for both multi-buffer calls.

**Remote transfer limits.** The setup parameter `p2p_transfer_direction_mode`
accepts the string `"reverse"` (default) or `"forward"`. The corresponding
enum values are `TransferDirectionMode.REVERSE` and
`TransferDirectionMode.FORWARD`. Forward mode supports a single destination
buffer per remote read and a single slice per remote write. Use Reverse mode
to transfer one object across multiple buffers.

### PyTorch tensors

These methods require a Real Client, PyTorch, and NumPy. Nonempty tensors
must reside on the CPU. The binding creates a contiguous copy when needed.
Tensors can have up to eight dimensions, including dimensions of length zero.

Supported types include `bool`, signed and unsigned 8-, 16-, 32-, and 64-bit
integers, `float16`, `bfloat16`, `float32`, `float64`, `float8_e4m3fn`, and
`float8_e5m2`. Choose a type that your local PyTorch and NumPy environment
can handle.

- `put_tensor(key, tensor)` returns a single status code.
  `batch_put_tensor(keys, tensors_list)` returns a status for each key.
  To specify a write policy, use `pub_tensor(key, tensor, config=None)`
  or `batch_pub_tensor(keys, tensors_list, config=None)`.
- `get_tensor(key, config=None)` returns a tensor or `None` on a miss or
  conversion failure. `batch_get_tensor(keys, config=None)` returns a list
  with a tensor or `None` at each input position.
- `get_tensor_into(key, buffer_ptr, size, config=None)` and
  `batch_get_tensor_into(keys, buffer_ptrs, sizes, config=None)` read into
  registered buffers and construct tensors from their contents. Allow
  space for the metadata. Use `get_size(key)` to obtain the total length.

On success, the tensor `_into` methods return a tensor or a list of
tensors. A nonempty tensor may share memory with the destination buffer.
Keep that buffer alive for as long as you use the tensor, or make an
independent copy with `tensor.clone()`. If the batch input lengths differ
or any pointer is zero, `batch_get_tensor_into()` returns a list of integer
error codes, one per key.

### Tensor parallelism

To let different processes read different shards, write the full tensor
once. When `tp_size > 1`, the length of the dimension selected by `split_dim`
must be divisible by `tp_size`. A single write creates all shards under keys
of the form `<key>_tp_<rank>`. Writes ignore `tp_rank`. On reads, `tp_rank`
selects one stored shard without splitting the tensor again.

```python
import torch

tensor = torch.arange(8, dtype=torch.float32).reshape(2, 4)
rc = store.put_tensor_with_tp("weight", tensor, tp_size=2, split_dim=1)
if rc != 0:
    raise RuntimeError(f"put_tensor_with_tp failed: {rc}")

shard = store.get_tensor_with_tp("weight", tp_rank=1, tp_size=2)
if shard is None:
    raise RuntimeError("missing weight_tp_1")
print(shard.shape)
```

Assuming both shard keys are new, this example writes `weight_tp_0` and
`weight_tp_1` and reads back the second shard with shape `(2, 2)`.
For `tp_size <= 1`, the methods use the original key. To remove shards,
delete the corresponding shard keys.

- `put_tensor_with_tp` and `batch_put_tensor_with_tp` take the key and
  tensor arguments followed by the optional arguments `tp_rank=0`,
  `tp_size=1`, and `split_dim=0`. The batch method takes `base_keys` and
  `tensors_list` as its first two arguments and returns one status per
  base key. If a write fails, some shards may already be stored.
- `pub_tensor_with_tp` and `batch_pub_tensor_with_tp` take an optional
  write policy, `config`, after the tensor argument and before the TP
  arguments.
- `get_tensor_with_tp` and `batch_get_tensor_with_tp` read the shard
  selected by `tp_rank` for one or more keys. Pass the same `tp_size`
  used for the write. The single-key read accepts `split_dim`, which has
  no effect on the stored shard. For `get_tensor_with_tp_into` and
  `batch_get_tensor_with_tp_into`, also supply the destination address
  and capacity after the key argument. The batch form takes two lists.
  All these reads accept a read policy in `config`.

### Safetensors files

Install `safetensors` to use the file operations.

- `save_tensor_to_safetensor(key, file_name=None)` saves the tensor under
  its original key in the file. The file name defaults to the key. The
  method returns `0` on success or a negative error code on failure.
- `load_tensor_from_safetensor(key, file_name)` loads the tensor with the
  matching name and writes it to the Store. If no name matches, it takes
  the first tensor in the file and stores it under the requested key.
  If you pass `key=None` or supply only `file_name=...`, it takes the first
  tensor and uses the file name as the Store key. The method returns the
  tensor loaded from the file on success or `None` on failure.

If a local replica already exists, a write can succeed and leave the old
value in place. Use `get_tensor(key)` to read the value held by the Store.

### Asynchronous calls

Import `MooncakeDistributedStoreAsync` from `mooncake.async_store`.
It inherits the selected backend's synchronous methods and runs them in
the event loop's default executor. Prefix a method name with `async_` to
call it asynchronously. The arguments, return values, and mode restrictions
are the same as for the synchronous method.

```python
from mooncake.async_store import MooncakeDistributedStoreAsync


async def round_trip(store: MooncakeDistributedStoreAsync, keys, values):
    rc = await store.async_put_batch(keys, values)
    if rc != 0:
        raise RuntimeError(f"put_batch failed: {rc}")
    return await store.async_get_batch(keys)
```

Pass an initialized `MooncakeDistributedStoreAsync` instance to `round_trip()`.
For batch writes from registered buffers, use `async_batch_put_from()`.
If you cancel the awaiting task, work that has already started in the
executor may continue. Confirm that the relevant calls have finished
before closing the client, unregistering memory, or reusing buffers.

## Return Values and Error Handling

**Misses and errors.** Both `get()` and `get_batch()` use an empty byte
string for a miss or a failed read. Use `get_into()` or `batch_get_into()`
when you need error codes. For example, `-704` means the object was not
found, `-600` indicates an invalid argument such as insufficient destination
capacity, and `-900` indicates an RPC failure. In Dummy mode, `batch_is_exist()`
preserves the error code for each key. If the entire RPC fails, every
entry contains the RPC error code.

**Zero-length writes.** `put(key, b"")` rejects an empty value.
When all parts are empty, `put_parts()` succeeds without creating an object.
For a zero-length `put_from()`, a Real Client skips the write and reports
success, while a Dummy Client reports an invalid argument. A tensor with
zero elements still has metadata and can be stored and retrieved as a tensor.

**Existing keys and duplicates in a batch.** If a replica already exists,
a write can succeed and preserve its value. Use a new key for each version.
Within a batch, `put_batch()` uses the first value for a repeated key,
`batch_put_from()` uses the last address and length, and `batch_put_tensor()`
uses the last valid tensor. Deduplicate keys before batch writes.

**Partial success.** `put_batch()` returns the first error in the batch
results. It does not roll back completed writes. Use `batch_put_from()`
and `batch_get_into()` for per-key results. For example, if one destination
buffer is too small, the other reads can still succeed. In this snippet,
`buffer_ptrs` and `sizes` provide registered buffer addresses and capacities
in the same order as `keys`.

```python
lengths = store.batch_get_into(keys, buffer_ptrs, sizes)
for key, n in zip(keys, lengths):
    if n == -704:
        print(key, "not found")
    elif n < 0:
        print(key, "read failed", n)
    else:
        print(key, "bytes read", n)
```

## Routing Policy

For reads and writes that accept `config`, omitting it or passing `None`
uses the Real Client's current runtime defaults. Passing an explicit
`P2PReadRouteConfig()` or `P2PWriteRouteConfig()` supplies every field
from that object. If you set just one field, the others retain the object's
initial values.

```python
from mooncake.store import P2PReadRouteConfig

policy = P2PReadRouteConfig()
policy.max_candidates = 1
policy.priority_limit = 100
value = store.get(key, config=policy)
```

### Fields shared by reads and writes

- `max_candidates` limits the number of candidate nodes per key. Reads
  default to `0`, which returns all eligible candidates. Writes default
  to `2`. Setting the write limit to `0` also returns all eligible
  candidates. This limit does not set the replica count.
- `tag_filters` defaults to an empty list. Routing excludes a segment if
  it carries any tag in the list.
- `priority_limit` defaults to `0`. Routing excludes segments with a lower
  priority.

The read policy applies when requesting read routes from the Master.
The client checks for a local replica first and can also use cached
locations if the route cache is enabled. The priority limit in the example
applies to new route queries.

### Fields specific to writes

- `strategy` defaults to `P2PClientSelectionStrategy.RANDOM`. The Master
  can examine nodes in their existing order (`ORDERED`), in random order
  (`RANDOM`), or in descending order of available capacity
  (`CAPACITY_PRIORITY`).
- `remote_weight` defaults to `0.5` and ranges from `0` to `1`. For an
  online client, `0` forces local writes and `1` restricts placement to
  remote candidates. Intermediate values affect the scores of local and
  remote candidates.
- `local_write_waterline` ranges from `0` to `1` and defaults to `0.5`.
  When `remote_weight` is strictly between `0` and `1`, the Real Client
  writes locally if utilization of eligible local storage is below this
  threshold. Set the threshold to `0` to disable this local write path.
- `top_tier_only` defaults to `True`. Capacity calculations include only
  eligible tiers with the highest priority. Set it to `False` to include
  all eligible tiers.
- `early_return` defaults to `True`. The Master can stop searching once
  it has enough candidates. With `max_candidates=0`, it still examines
  every node.

Setting `local_write_waterline` and `remote_weight` both to `0` or both
to `1` causes the write to fail with an invalid argument error.
