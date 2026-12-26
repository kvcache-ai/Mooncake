# Store-P2P C++ API Reference

This page covers in-process methods and local RPCs on `RealClient`, in-process methods on `P2PClientService`, and peer RPCs handled by `ClientRpcService`. All interfaces are in the `mooncake` namespace. Lengths and capacities are in bytes.

- **Source integration** — For an in-tree build, use C++20, enable `WITH_STORE_P2P=ON`, and link against the CMake target `mooncake_store_p2p`.
- **Headers** — Header paths are relative to `mooncake-store-p2p/include/`. When `BUILD_SHARED_LIBS` is enabled, the component installs the shared library. The install rules do not include the C++ headers.
- **Return types** — For `tl::expected<T, ErrorCode>`, `has_value()` indicates whether the call succeeded. A successful call yields a value of type `T`. If `T` is `void`, success carries no payload.
- **RPC compatibility** — A Real Client and its local Dummy Clients must agree on RPC method names and response types. The same requirement applies to peers. Changes to the query, deletion, or read lease release interfaces require coordinated upgrades of callers and servers.

## RealClient

Declared in `client/p2p_real_client.h`. The `RealClient` class registers local RPC handlers. The corresponding `DummyClient` methods are declared in `client/p2p_dummy_client.h`.

| Interface alias | Native type |
| --- | --- |
| `ClientConfig` | `P2PClientConfig` |
| `ReadConfig` | `P2PReadRouteConfig` |
| `WriteConfig` | `P2PWriteRouteConfig` |
| `ObjectDescriptor` | `P2PRouteDescriptor` |

### Construction, Initialization, and Shutdown

#### RealClient::RealClient

```cpp
RealClient();
```

Constructs an uninitialized Real Client without registering it with the process-wide resource tracker.

#### RealClient::create

```cpp
static std::shared_ptr<RealClient> create();
```

Creates a Real Client under shared ownership and registers the instance with the process-wide resource tracker.

- **Return value** — A `std::shared_ptr<RealClient>` pointing to the uninitialized instance.
- **Signal handling** — The first time the resource tracker runs in a standalone C++ process, it sets the calling thread's signal mask and starts a thread that waits for signals.

#### RealClient::setup (embedded client)

```cpp
int setup(const ClientConfig& config);
```

Initializes an in-process Real Client. This overload leaves the Dummy RPC listener disabled.

- `config` — Client configuration, including the Transfer Engine (TE) connection, local storage tiers, and Master endpoint.
- **Return value** — `0` on success or a negative value on failure.
- **Constraints** — An initialized or closed instance rejects further calls to `setup`. The method can return `0` even if the service starts in `LOCAL_ONLY` or `DEGRADED` mode.

#### RealClient::setup (Dummy RPC options)

```cpp
tl::expected<void, ErrorCode> setup(
    const ClientConfig& config, bool enable_dummy_service,
    size_t rpc_thread_count = 1, uint16_t rpc_port = 50052,
    uint16_t dummy_heartbeat_rpc_port = 0);
```

Initializes a Real Client and optionally enables RPCs for Dummy Clients on the same host.

- `config` — Client configuration. The Unix domain socket named by `ipc_socket_path` handles shared memory registration.
- `enable_dummy_service` — Required. Set to `true` to enable Dummy RPCs and heartbeat monitoring.
- `rpc_thread_count` — Number of threads that handle Dummy Client requests.
- `rpc_port` — Port for the Dummy RPC listener, which binds to `127.0.0.1`.
- `dummy_heartbeat_rpc_port` — Dummy heartbeat port. Set to `0` to share the main Dummy RPC listener.
- **Return value** — No payload on success. Initialization fails if a nonzero heartbeat port matches the main Dummy RPC port.
- **Constraints** — This overload and the single-argument `setup` are both in-process methods. The `config.client_rpc_port` field sets the peer RPC port separately.

#### RealClient::wait_dummy_rpc_server

```cpp
int wait_dummy_rpc_server();
```

Blocks until the Dummy RPC server exits, then cleans up the Real Client.

- **Return value** — `0` on normal exit. Returns a negative value if the server was never enabled, if it exits unexpectedly, or if cleanup fails.
- **Constraints** — Requires an instance with Dummy RPCs enabled. Concurrent or repeated waits on the same instance are unsupported.

#### RealClient::tear_down_all

```cpp
int tear_down_all();
```

Shuts down the client and its service and releases shared memory mappings.

- **Return value** — `0` on success or a negative value if cleanup fails.
- **Constraints** — A closed instance cannot be reinitialized. Before shutdown, wait for in-flight reads and writes to finish and unregister application buffers.

#### RealClient::~RealClient

```cpp
~RealClient();
```

Releases the resources owned by the instance. Call `tear_down_all()` to check the shutdown result.

### Client Status

#### RealClient::is_initialized

```cpp
bool is_initialized() const;
```

Checks whether the Real Client has completed local initialization.

- **Return value** — In the `READY` state, the method returns `true`. In all other states, it returns `false`. This flag does not indicate cluster membership.

#### RealClient::get_service_state

```cpp
std::string get_service_state() const;
```

Returns the current service state.

- **Return value** — A state string such as `ONLINE`, `LOCAL_ONLY`, or `DEGRADED`. Returns an empty string if the service is unavailable.

#### RealClient::get_hostname

```cpp
std::string get_hostname() const;
```

Queries the local TE endpoint.

- **Return value** — A string containing the host address and TE port, or an empty string if the service is unavailable.

#### RealClient::get_deployment_mode

```cpp
DeploymentMode get_deployment_mode() const;
```

Identifies the client architecture.

- **Return value** — Always `DeploymentMode::P2P`, regardless of initialization or shutdown state.

### Writing Byte Sequences

#### RealClient::put

```cpp
int put(const std::string& key, std::span<const char> value,
        const std::optional<WriteConfig>& config = std::nullopt);
```

Writes a contiguous byte sequence as one object.

- `key` — Nonempty object key.
- `value` — Nonempty view of CPU-readable bytes. The underlying storage must remain valid until the call returns.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — `0` on success or a negative value on failure.
- **Constraints** — A successful write may leave an existing value unchanged. It does not guarantee that the Master has received the replica location.

#### RealClient::put_parts

```cpp
int put_parts(
    const std::string& key, std::vector<std::span<const char>> values,
    const std::optional<WriteConfig>& config = std::nullopt);
```

Concatenates byte ranges in input order and writes them as one object.

- `key` — Nonempty object key.
- `values` — Ordered list of byte views. Empty ranges are skipped.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — `0` on success or a negative value on failure. If the list is empty or all ranges are empty, an initialized client returns `0` without writing an object.

#### RealClient::put_batch

```cpp
int put_batch(
    const std::vector<std::string>& keys,
    const std::vector<std::span<const char>>& values,
    const std::optional<WriteConfig>& config = std::nullopt);
```

Writes multiple objects and reports one status for the entire batch.

- `keys` — List of nonempty object keys.
- `values` — One byte view per object. The list must have the same length as `keys`.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — `0` if all writes succeed. Otherwise, returns the result of the first failed write in input order.
- **Batch semantics** — For duplicate keys, the first value is used. Other writes may have succeeded even if the batch reports a failure.

#### RealClient::batch_put_with_metadata

```cpp
std::vector<int> batch_put_with_metadata(
    const std::vector<std::string>& keys,
    const std::vector<std::span<const char>>& metadata,
    const std::vector<std::span<const char>>& values,
    const std::optional<WriteConfig>& config);
```

Writes a batch of objects. Each object contains a metadata prefix followed by its payload.

- `keys` — Object keys. Results follow the input order.
- `metadata` — Metadata prefixes. The list must have the same length as `keys`.
- `values` — Payloads. The list must have the same length as `keys`.
- `config` — Explicit write routing options or `std::nullopt`. This argument is required.
- **Return value** — One result per key in input order, with `0` for success and a negative value for failure.
- **Batch semantics** — Duplicate keys use the last prefix and payload pair. Reads return the complete object. The application must track the prefix length.

### Buffer Registration

#### RealClient::register_buffer

```cpp
int register_buffer(void* buffer, size_t size);
```

Registers application-owned memory for data transfers.

- `buffer` — Non-null starting address of the region.
- `size` — Nonzero length of the region in bytes.
- **Return value** — `0` on success or a negative value on failure.
- **Constraints** — The application retains ownership. The address must remain stable for the duration of the registration. With KVCS enabled, the region must lie within a live `ShmHelper` allocation.

#### RealClient::unregister_buffer

```cpp
int unregister_buffer(void* buffer);
```

Unregisters a transfer buffer.

- `buffer` — Starting address supplied at registration.
- **Return value** — `0` on success or a negative value on failure.
- **Constraints** — The application may free the memory only after all in-flight operations finish and unregistration succeeds.

### Writing from Registered Buffers

Each object's source data must remain valid and unmodified until the transfer completes. In `FORWARD` mode, each remote write supports only one source slice per object. Even contiguous memory can span multiple slices if its length exceeds `MAX_SLICE_SIZE`.

#### RealClient::put_from

```cpp
int put_from(
    const std::string& key, void* buffer, size_t size,
    const std::optional<WriteConfig>& config = std::nullopt);
```

Writes one object from a registered buffer.

- `key` — Nonempty object key.
- `buffer` — Readable address in a registered source buffer.
- `size` — Number of valid bytes.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — `0` on success or a negative value on failure. When `size == 0`, an initialized client returns `0` without submitting a write.

#### RealClient::put_from_with_metadata

```cpp
int put_from_with_metadata(
    const std::string& key, void* buffer, void* metadata_buffer,
    size_t size, size_t metadata_size,
    const std::optional<WriteConfig>& config = std::nullopt);
```

Stores a metadata prefix and a payload as a single object.

- `key` — Nonempty object key.
- `buffer` — Registered address of the payload.
- `metadata_buffer` — Registered address of the prefix. The prefix precedes the payload in the stored object.
- `size` — Payload length.
- `metadata_size` — Prefix length.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — `0` on success. Any nonzero value, including a positive value, indicates failure.
- **Constraints** — Each nonempty range requires a valid address. If both lengths are zero, an initialized client returns `0` without writing an object. This method supports in-process calls only.

#### RealClient::batch_put_from

```cpp
std::vector<int> batch_put_from(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes,
    const std::optional<WriteConfig>& config = std::nullopt);
```

Writes a batch of objects from registered buffers, with one buffer per key.

- `keys` — Object keys. Results follow the input order.
- `buffers` — Source addresses. The list must have the same length as `keys`.
- `sizes` — Number of valid bytes in each source buffer. The list must have the same length as `buffers`.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — One result per key in input order, with `0` for success and a negative value for failure.
- **Constraints** — For duplicate keys, the last buffer is used. Mismatched input vector lengths cause the entire batch to fail.

#### RealClient::batch_put_from_multi_buffers

```cpp
std::vector<int> batch_put_from_multi_buffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<WriteConfig>& config = std::nullopt);
```

Writes a batch of objects from groups of registered source buffers. Each key can have multiple ranges.

- `keys` — Object keys. Results follow the input order.
- `all_buffers` — One group of source addresses per key. The outer vector must have the same length as `keys`.
- `all_sizes` — Number of valid bytes in each range. Both vector dimensions must match `all_buffers`.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — One result per key in input order, with `0` for success and a negative value for failure.
- **Constraints** — The service submits each occurrence of a duplicate key independently. Each address must have a corresponding length. Forward writes to a peer support only one source slice per object.

### Reads

#### RealClient::get_buffer

```cpp
std::shared_ptr<BufferHandle> get_buffer(
    const std::string& key,
    const std::optional<ReadConfig>& config = std::nullopt);
```

Allocates a buffer from the client pool and reads the entire object into it.

- `key` — Nonempty object key.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- **Return value** — A `std::shared_ptr<BufferHandle>` on success or `nullptr` on a miss or read failure.
- **Lifetime** — The handle owns the buffer. The address returned by `ptr()` becomes invalid when the last reference to the handle is released.

#### RealClient::batch_get_buffer

```cpp
std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer(
    const std::vector<std::string>& keys,
    const std::optional<ReadConfig>& config = std::nullopt);
```

Reads a batch of objects. Each successful result holds a separate buffer handle.

- `keys` — Object keys. Results follow the input order.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- **Return value** — A vector of the same length as `keys`. A miss or read failure produces `nullptr` at the corresponding position.

#### RealClient::get_into

```cpp
int64_t get_into(
    const std::string& key, void* buffer, size_t size,
    const std::optional<ReadConfig>& config = std::nullopt);
```

Reads an object into a registered destination buffer.

- `key` — Nonempty object key.
- `buffer` — Writable address in a registered destination buffer.
- `size` — Destination capacity. A successful read leaves bytes beyond the end of the object unchanged.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- **Return value** — The number of bytes read on success or a negative value on failure. The read fails if the destination is too small.

#### RealClient::batch_get_into

```cpp
std::vector<int64_t> batch_get_into(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes,
    const std::optional<ReadConfig>& config = std::nullopt);
```

Reads a batch of objects into registered destination buffers, with one buffer per key.

- `keys` — Object keys. Results follow the input order.
- `buffers` — Destination addresses. The list must have the same length as `keys`.
- `sizes` — Destination capacities. The list must have the same length as `buffers`.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- **Return value** — One result per key, giving the number of bytes read or a negative value on failure.
- **Constraints** — Mismatched list lengths cause the entire batch to fail. Insufficient capacity in one destination affects only that entry.

#### RealClient::batch_get_into_multi_buffers

```cpp
std::vector<int> batch_get_into_multi_buffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    bool aggregate_same_segment_task,
    const std::optional<ReadConfig>& config = std::nullopt);
```

Reads each object into a group of registered destination buffers in the order given by the address list.

- `keys` — Object keys. Results follow the input order.
- `all_buffers` — One group of registered destination addresses per key. The outer vector must have the same length as `keys`.
- `all_sizes` — Capacity of each destination buffer. Both vector dimensions must match `all_buffers`.
- `aggregate_same_segment_task` — Reserved. This parameter currently has no effect on execution.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- **Return value** — One `int` per key, giving the number of bytes read or a negative value on failure.
- **Constraints** — The byte count for each object must fit in an `int`. A forward read from a peer can use only one destination buffer per object.

### Existence, Size, and Replica Queries

In-process callers and Dummy Clients making local RPCs use the same method names and return types for these queries.

#### RealClient::is_exist

```cpp
int is_exist(const std::string& key);
```

Checks whether a key exists.

- `key` — Nonempty object key.
- **Return value** — `1` if the key exists, `0` on a miss, or a negative value on failure.
- **Constraints** — A route in the Master's table can yield `1` even when no replica is currently readable.
- **Local RPC** — `DummyClient::is_exist`.

#### RealClient::batch_is_exist

```cpp
std::vector<int> batch_is_exist(const std::vector<std::string>& keys);
```

Checks whether each key in a batch exists.

- `keys` — Object keys. Results follow the input order.
- **Return value** — One result per key, with `1` for a hit, `0` for a miss, or a negative value on failure. If the entire local RPC fails, the Dummy Client returns a vector of negative values with one entry per input key.
- **Local RPC** — `DummyClient::batch_is_exist`.

#### RealClient::get_size

```cpp
int64_t get_size(const std::string& key);
```

Queries the size of an object.

- `key` — Nonempty object key.
- **Return value** — The object size in bytes on success or a negative value on a miss or query failure.
- **Local RPC** — `DummyClient::get_size`.

#### RealClient::get_replica_desc

```cpp
std::vector<ObjectDescriptor> get_replica_desc(const std::string& key);
```

Queries replica locations for one key.

- `key` — Nonempty object key.
- **Return value** — A vector of `ObjectDescriptor` entries. A local hit returns only the local descriptor. An online client queries the Master on a local miss. If the key cannot be found or the query fails, the result is empty.
- **Local RPC** — `DummyClient::get_replica_desc`.

#### RealClient::batch_get_replica_desc

```cpp
std::map<std::string, std::vector<ObjectDescriptor>> batch_get_replica_desc(
    const std::vector<std::string>& keys);
```

Queries replica locations for multiple keys.

- `keys` — Keys to query. Duplicate keys share one entry in the result.
- **Return value** — A map from keys to vectors of `ObjectDescriptor` entries. The map omits keys that were missing or whose queries failed.
- **Constraints** — An online client queries the Master directly. A local replica may be absent from the result until its location is published.
- **Local RPC** — `DummyClient::batch_get_replica_desc`.

### Deletion

These methods support both in-process calls and local RPCs from a Dummy Client. Cross-node deletion is non-atomic. The caller must prevent concurrent writes and replication of the affected keys.

#### RealClient::remove

```cpp
int remove(const std::string& key, bool force = false);
```

Deletes replicas of the key on all known owners and on the local node.

- `key` — Nonempty object key.
- `force` — Reserved. Both values have the same effect.
- **Return value** — `0` on success or a negative value on failure.
- **Constraints** — In local-only or degraded mode, only local replicas are deleted. A cross-node deletion can partially succeed.
- **Local RPC** — `DummyClient::remove`.

#### RealClient::remove_local

```cpp
int remove_local(const std::string& key);
```

Deletes replicas of the key from all local storage tiers.

- `key` — Nonempty object key.
- **Return value** — `0` on success or a negative value on a local miss or other failure.
- **Local RPC** — `DummyClient::remove_local`.

#### RealClient::remove_by_regex

```cpp
long remove_by_regex(const std::string& str, bool force = false);
```

Deletes keys matching a regular expression from each target node's local index.

- `str` — ECMAScript regular expression. A substring match is sufficient. An empty expression matches every key.
- `force` — Reserved. Both values have the same effect.
- **Return value** — The sum of the per-node deletion counts on success or a negative value on failure.
- **Constraints** — An online client includes all registered nodes and the local node. In local-only or degraded mode, only the local node is affected.
- **Local RPC** — `DummyClient::remove_by_regex`.

#### RealClient::remove_all

```cpp
long remove_all(bool force = false);
```

Clears the caches on all registered nodes and the local node. In local-only or degraded mode, it clears only the local cache.

- `force` — Reserved. Both values have the same effect.
- **Return value** — The sum of the per-node deletion counts on success or a negative value on failure.
- **Constraints** — Each node counts a given key separately. A failure does not roll back completed deletions.
- **Local RPC** — `DummyClient::remove_all`.

#### RealClient::remove_all_local

```cpp
long remove_all_local();
```

Clears this Real Client's local cache, affecting all callers that share the instance.

- **Return value** — The number of distinct local keys deleted or a negative value on failure. Replicas of the same key in multiple tiers count once.
- **Local RPC** — `DummyClient::remove_all_local`.

### Local RPCs — Handshake, Heartbeats, and Shared Memory

The entries below pair each server-side `RealClient` signature with the corresponding Dummy Client call. The `client_id` identifies the client instance in the Dummy Client process. Shared memory registration passes file descriptors over a Unix domain socket.

#### RealClient::service_ready

```cpp
tl::expected<DeploymentMode, ErrorCode> service_ready();
```

Checks whether the Real Client is ready and queries its deployment mode.

- **Return value** — `DeploymentMode::P2P` when ready. The handshake fails if the Real Client is not yet ready, is shutting down, or has closed.
- **Local RPC** — Handshake request from `DummyClient::setup`.

#### RealClient::ping

```cpp
tl::expected<DummyHeartbeatResponse, ErrorCode> ping(const UUID& client_id);
```

Updates the Dummy Client's liveness record and queries the current number of mappings.

- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — A `DummyHeartbeatResponse` on success. The `status` field reports the service status, and `mapped_shm_count` gives the number of shared memory segments mapped for this Dummy Client. The request fails if the heartbeat queue is full.
- **Local RPC** — Background heartbeat from the Dummy Client. If `dummy_heartbeat_rpc_port` is zero, heartbeats share the main RPC port. A nonzero value selects a dedicated port.

#### RealClient::unregister_shm_buffer

```cpp
tl::expected<void, ErrorCode> unregister_shm_buffer(
    uint64_t dummy_base_addr, const UUID& client_id);
```

Removes one shared memory mapping from the Real Client.

- `dummy_base_addr` — Registered base address of the segment in the Dummy Client process.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — No payload on success. An absent mapping also counts as success. Concurrent cleanup of the same group of mappings can cause the call to fail.
- **Constraints** — Removing the mapping on the Real Client does not free the memory in the Dummy Client process.
- **Local RPC** — `DummyClient::unregister_buffer`.

#### RealClient::unmap_shm

```cpp
tl::expected<void, ErrorCode> unmap_shm(const UUID& client_id);
```

Removes all shared memory mappings for the specified Dummy Client from the Real Client.

- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — Succeeds when all mappings have been removed or the group is already absent.
- **Local RPC** — `DummyClient::unregister_shm` and `DummyClient::tear_down_all`.

### Local RPCs — Byte Reads and Writes

These methods use the Dummy Client's shared buffer pool, whose size is set by `DummyClientConfig::local_buffer_size`. Nonempty requests require a valid shared memory context and buffer pool. Byte reads return a copy of the object to the Dummy Client. The `BufferHandle` stays in the Real Client process.

#### RealClient::put_dummy_helper

```cpp
tl::expected<void, ErrorCode> put_dummy_helper(
    const std::string& key, std::span<const char> value,
    const std::optional<WriteConfig>& config, const UUID& client_id);
```

Writes the contiguous bytes in the RPC request under the specified key.

- `key` — Nonempty object key.
- `value` — Nonempty byte view.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — No payload on success.
- **Local RPC** — `DummyClient::put`.

#### RealClient::put_parts_dummy_helper

```cpp
tl::expected<void, ErrorCode> put_parts_dummy_helper(
    const std::string& key, std::vector<std::span<const char>> values,
    const std::optional<WriteConfig>& config, const UUID& client_id);
```

Concatenates the byte ranges in the request in order and writes them as one object.

- `key` — Nonempty object key.
- `values` — Ordered list of byte views.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — No payload on success. If all ranges are empty, the client skips the write.
- **Local RPC** — `DummyClient::put_parts`.

#### RealClient::put_batch_dummy_helper

```cpp
tl::expected<void, ErrorCode> put_batch_dummy_helper(
    const std::vector<std::string>& keys,
    const std::vector<std::span<const char>>& values,
    const std::optional<WriteConfig>& config, const UUID& client_id);
```

Writes the values sent in the RPC request and reports one status for the entire batch.

- `keys` — List of nonempty object keys.
- `values` — Byte views. The list must have the same length as `keys`.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — No payload if all writes succeed. If any write fails, the method returns the first error in input order. Completed writes are not rolled back.
- **Constraints** — Duplicate keys use the first value supplied for that key.
- **Local RPC** — `DummyClient::put_batch`.

#### RealClient::get_dummy_helper

```cpp
tl::expected<std::string, ErrorCode> get_dummy_helper(
    const std::string& key, const std::optional<ReadConfig>& config,
    const UUID& client_id);
```

Reads an object and copies its bytes into the RPC response.

- `key` — Nonempty object key.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — A `std::string` that owns a copy of the object.
- **Local RPC** — `DummyClient::get`.

#### RealClient::get_batch_dummy_helper

```cpp
std::vector<tl::expected<std::string, ErrorCode>> get_batch_dummy_helper(
    const std::vector<std::string>& keys,
    const std::optional<ReadConfig>& config, const UUID& client_id);
```

Reads a batch of objects and returns a separate copy of each object's bytes.

- `keys` — Object keys. Results follow the input order.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — One result per key. Each successful entry contains a `std::string`. Empty input returns an empty vector.
- **Local RPC** — `DummyClient::get_batch`.

### Local RPCs — Registered Shared Memory

Each address range must lie entirely within the requested size of a single registered segment. Transfers may still access shared memory after an RPC timeout. Do not reuse, unregister, or free the region until all in-flight accesses have ended.

#### RealClient::batch_put_from_dummy_helper

```cpp
std::vector<tl::expected<void, ErrorCode>> batch_put_from_dummy_helper(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& dummy_buffers,
    const std::vector<size_t>& sizes,
    const std::optional<WriteConfig>& config, const UUID& client_id);
```

Writes a batch of objects from shared memory registered by the Dummy Client.

- `keys` — Object keys. Results follow the input order.
- `dummy_buffers` — Source addresses in the Dummy Client process.
- `sizes` — Number of valid bytes in each source buffer.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — One write status per key.
- **Constraints** — The address, length, and key lists must have the same length. Any out-of-bounds range causes the entire batch to fail. The single-key `DummyClient::put_from` method rejects zero-length writes.
- **Local RPC** — `DummyClient::put_from` and `DummyClient::batch_put_from`.

#### RealClient::batch_get_into_dummy_helper

```cpp
std::vector<tl::expected<int64_t, ErrorCode>> batch_get_into_dummy_helper(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& buffers, const std::vector<size_t>& sizes,
    const std::optional<ReadConfig>& config, const UUID& client_id);
```

Reads a batch of objects into shared memory registered by the Dummy Client.

- `keys` — Object keys. Results follow the input order.
- `buffers` — Destination addresses in the Dummy Client process.
- `sizes` — Capacity of each destination buffer.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- `client_id` — The calling Dummy Client's `UUID`.
- **Return value** — One result per key. Each successful entry gives the number of bytes read.
- **Constraints** — Mismatched vector lengths or an out-of-bounds range cause the entire batch to fail. A valid destination with insufficient capacity affects only the corresponding entry.
- **Local RPC** — `DummyClient::get_into` and `DummyClient::batch_get_into`.

## P2PClientService

The server-side peer RPC methods are declared in `client/client_rpc_service.h`. Request and response types are defined in `client/client_rpc_types.h`, and the corresponding client methods are declared in `client/peer_client.h`.

Peer RPCs use `P2PClientConfig::client_rpc_port`. Until an asynchronous call completes, keep the request object, the memory backing any key or regular expression, and the transfer buffers valid. The return values below describe the completed calls. The service rejects requests while it is not ready or after it stops accepting the requested operation.

### Peer RPCs — Reverse Reads and Writes

These methods apply to `TransferDirectionMode::REVERSE`. Each call handles one key and accepts multiple buffer descriptors.

#### ClientRpcService::read_remote_data

```cpp
async_simple::coro::Lazy<tl::expected<void, ErrorCode>> read_remote_data(
    const RemoteReadRequest& request);
```

Reads the entire object on the storage node and writes the data into the requester's destination buffers.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.dest_buffers` — Nonempty `std::vector<RemoteBufferDesc>` listing destination buffers in the order in which they are filled.
- **Return value** — No payload on success. The read fails if the local replica is missing or the combined descriptor length differs from the object size.
- **Constraints** — Descriptor lengths specify the exact number of bytes to transfer. If the destination buffers have excess capacity, the descriptors must cover only the bytes to be written.
- **Peer client methods** — `PeerClient::async_read_remote_data` and `PeerClient::read_remote_data`.

#### ClientRpcService::write_remote_data

```cpp
async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>> write_remote_data(
    const RemoteWriteRequest& request);
```

Reads bytes from the requester's source buffers and writes an object on the storage node.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.src_buffers` — Nonempty `std::vector<RemoteBufferDesc>`. Source ranges are concatenated in the order supplied.
- `request.target_tier_id` — Optional storage tier `UUID`. If omitted, the storage node selects the tier.
- **Return value** — The `UUID` of the tier that stores the replica. TE must be able to access the selected tier directly.
- **Constraints** — The write length is the sum of the source range lengths. Each descriptor must specify a valid endpoint, a valid address, and a nonzero length.
- **Peer client methods** — `PeerClient::async_write_remote_data` and `PeerClient::write_remote_data`.

### Peer RPCs — Forward Reads

In `TransferDirectionMode::FORWARD` mode, a read can use only one destination buffer per object.

#### ClientRpcService::pin_key

```cpp
tl::expected<PinKeyResponse, ErrorCode> pin_key(
    const PinKeyRequest& request);
```

Acquires a read lease on the specified replica.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.target_tier_id` — Optional storage tier `UUID`. If omitted, the storage node selects the tier.
- **Return value** — `PinKeyResponse::remote_buffer` describes the source buffer, and `read_operation_id` identifies the read operation. The replica must exist on a tier that TE can address directly.
- **Constraints** — The address remains valid only for the lifetime of the lease. After a successful forward read, the storage node releases the pin when the lease expires.
- **Peer client methods** — `PeerClient::async_pin_key` and `PeerClient::pin_key`.

#### ClientRpcService::unpin_key

```cpp
tl::expected<void, ErrorCode> unpin_key(const UnpinKeyRequest& request);
```

Releases a read lease early.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.read_operation_id` — Nonzero read operation ID returned by `pin_key` for the same key.
- **Return value** — No payload on success. Release can fail if the ID does not match the pinned key or if the lease has expired.
- **Constraints** — This method allows early release after a failed forward transfer. Keep the lease while any transfer can still access the source buffer.
- **Peer client methods** — `PeerClient::async_unpin_key` and `PeerClient::unpin_key`.

### Peer RPCs — Forward Writes

In `TransferDirectionMode::FORWARD` mode, a write can use only one source slice per object. Even contiguous memory may be split into multiple slices.

#### ClientRpcService::pre_write

```cpp
tl::expected<PreWriteResponse, ErrorCode> pre_write(
    const PreWriteRequest& request);
```

Reserves space for a new object without committing it. TE can write directly to the reserved memory.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.size_bytes` — Number of bytes to write, expressed as a positive `uint64_t`.
- `request.target_tier_id` — Optional storage tier `UUID`. If omitted, the storage node selects the tier.
- **Return value** — `PreWriteResponse::remote_buffer` describes the destination buffer, and `write_operation_id` identifies the write operation. The service rejects a new request if the key already has an active write reservation.
- **Constraints** — The returned address remains valid only while the reservation is active.
- **Peer client methods** — `PeerClient::async_pre_write` and `PeerClient::pre_write`.

#### ClientRpcService::write_commit

```cpp
tl::expected<void, ErrorCode> write_commit(
    const WriteCommitRequest& request);
```

Commits a write reservation after the data transfer completes.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.write_operation_id` — Nonzero write operation ID returned by `pre_write` for the same key.
- **Return value** — No payload on success. The commit fails if the reservation is missing, the lease has expired, or the operation ID does not match.
- **Constraints** — The entire transfer must finish before commit. A successful commit does not guarantee that the Master has received the asynchronous route update.
- **Peer client methods** — `PeerClient::async_write_commit` and `PeerClient::write_commit`.

#### ClientRpcService::write_revoke

```cpp
tl::expected<void, ErrorCode> write_revoke(
    const WriteRevokeRequest& request);
```

Revokes an uncommitted write reservation.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.write_operation_id` — Nonzero write operation ID returned by `pre_write` for the same key.
- **Return value** — Succeeds if the reservation is revoked or already absent. Revocation fails if the ID does not match the active reservation.
- **Constraints** — Do not revoke a reservation while any transfer can still access the destination buffer. Revocation leaves committed objects intact.
- **Peer client methods** — `PeerClient::async_write_revoke` and `PeerClient::write_revoke`.

### Peer RPCs — Remote Deletion

Each remote deletion acknowledges the result on one storage node, identified by `request.client_id`. Multiple replicas of a key on different tiers of that node count once.

#### ClientRpcService::remove_remote_data

```cpp
async_simple::coro::Lazy<tl::expected<void, ErrorCode>> remove_remote_data(
    const RemoteRemoveRequest& request);
```

Deletes local replicas of the key on the target node.

- `request.key` — Nonempty object key of type `std::string_view`.
- `request.client_id` — The intended storage node's `UUID`. It must match the receiving node's own ID.
- **Return value** — Succeeds if the key is deleted or already absent from the node. The node rejects deletion if the ID does not match.
- **Peer client methods** — `PeerClient::async_remove_remote_data` and `PeerClient::remove_remote_data`.

#### ClientRpcService::remove_by_regex_remote_data

```cpp
async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
remove_by_regex_remote_data(const RemoteRemoveByRegexRequest& request);
```

Deletes local keys on the target node that match a regular expression.

- `request.pattern` — ECMAScript regular expression. A substring match is sufficient. An empty expression matches every key.
- `request.client_id` — The intended storage node's `UUID`. It must match the receiving node's own ID.
- **Return value** — The number of distinct keys deleted on the node. The node rejects deletion if the expression is invalid or the node ID does not match.
- **Peer client methods** — `PeerClient::async_remove_by_regex_remote_data`.

#### ClientRpcService::remove_all_remote_data

```cpp
async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
remove_all_remote_data(const RemoteRemoveAllRequest& request);
```

Clears the local cache on the specified storage node.

- `request.client_id` — The intended storage node's `UUID`. It must match the receiving node's own ID.
- **Return value** — The number of distinct keys deleted on the node. The node rejects deletion if the ID does not match.
- **Peer client methods** — `PeerClient::async_remove_all_remote_data`.

### In-Process API — Lifecycle

The in-process methods of `P2PClientService` are declared in `client/p2p_client_service.h`.

#### P2PClientService::P2PClientService

```cpp
P2PClientService(const std::string& metadata_connstring,
                 uint16_t http_port = 9003, bool enable_http_server = true,
                 const std::map<std::string, std::string>& labels = {},
                 bool enable_metric_collection = true);
```

Constructs a service instance. Data operations require a successful call to `init`.

- `metadata_connstring` — TE metadata connection string.
- `http_port` — Listening port for the client's HTTP server.
- `enable_http_server` — Whether to enable the client's HTTP server.
- `labels` — Metric labels.
- `enable_metric_collection` — Whether to collect client metrics.

#### P2PClientService::create

```cpp
static std::optional<std::shared_ptr<P2PClientService>> create(
    const P2PClientConfig& config);
```

Creates and initializes a service instance.

- `config` — A complete `P2PClientConfig`. If the caller supplies an initialized `transfer_engine` and leaves the connection string empty, the service uses the engine's metadata connection string.
- **Return value** — On success, the method returns a `std::shared_ptr<P2PClientService>` wrapped in `std::optional`. On initialization failure, it logs the underlying error and returns `std::nullopt`.
- **Service state** — The service can start successfully in `LOCAL_ONLY` or `DEGRADED` mode. Call `get_health_status()` to check its current state.

#### P2PClientService::init

```cpp
ErrorCode init(const P2PClientConfig& config);
```

Initializes a previously constructed service instance.

- `config` — Client configuration consistent with the constructor arguments. Setting `start_local_only` to `true` starts the service in local-only mode.
- **Return value** — The initialization status. An initialized or stopped instance cannot be initialized again.
- **Service state** — If the initial connection to the Master or registration fails, the service can still start successfully in `DEGRADED` mode.

#### P2PClientService::unregister_client

```cpp
tl::expected<void, ErrorCode> unregister_client();
```

Leaves the cluster and enters `LOCAL_ONLY` mode while retaining the local cache and the ability to read and write locally.

- **Return value** — Succeeds if deregistration completes or the service is already in `LOCAL_ONLY` mode. Fails if initialization is incomplete or the service is stopping or stopped.
- **Constraints** — The service may have entered `LOCAL_ONLY` mode even if cluster cleanup failed. This class has no public method for re-registering.

#### P2PClientService::stop

```cpp
void stop();
```

Stops accepting new requests, waits for in-flight operations, and stops background services.

- **Return value** — None.
- **Constraints** — During shutdown, the service can still accept completion and release requests for existing leases. This call may block until those leases end or expire. A stopped instance cannot be initialized again.

#### P2PClientService::destroy

```cpp
void destroy();
```

Releases the stopped service's communication resources, storage, and internal buffers.

- **Return value** — None. Cleanup errors are logged.
- **Constraints** — The service must be stopped before explicit destruction. Do not call this method concurrently with other operations.

#### P2PClientService::~P2PClientService

```cpp
~P2PClientService();
```

Stops the service and releases its internal resources.

- **Lifetime** — The application retains ownership of external memory it registers directly. This memory must remain valid until all related operations complete and unregistration succeeds.

### In-Process API — Memory Registration

#### P2PClientService::register_transfer_buffer

```cpp
tl::expected<void, ErrorCode> register_transfer_buffer(
    void* addr, size_t length, const std::string& location,
    bool update_metadata = true);
```

Registers an application-owned transfer buffer according to the transfer mode.

- `addr` — Non-null starting address of the region.
- `length` — Nonzero length of the region in bytes.
- `location` — TE memory location identifier, such as `"cpu:0"` or `"*"`.
- `update_metadata` — Whether to update TE memory registration metadata.
- **Return value** — No payload on success. The call fails if the address range is invalid or TE cannot register the region.
- **Access permissions** — Remote access is enabled automatically for reverse transfers or when local transfers use TE.

#### P2PClientService::register_local_memory

```cpp
tl::expected<void, ErrorCode> register_local_memory(
    void* addr, size_t length, const std::string& location,
    bool remote_accessible = true, bool update_metadata = true);
```

Registers application memory with explicit remote access permissions.

- `addr` — Non-null starting address of the region.
- `length` — Nonzero length of the region in bytes.
- `location` — TE memory location identifier, such as `"cpu:0"` or `"*"`.
- `remote_accessible` — Whether remote nodes can access this region.
- `update_metadata` — Whether to update TE memory registration metadata.
- **Return value** — No payload on success. The call fails if the address range is invalid, TE registration fails, or the service is shutting down.
- **Constraints** — Adding the length to the starting address must not overflow. The application retains ownership of the memory.

#### P2PClientService::unregister_local_memory

```cpp
tl::expected<void, ErrorCode> unregister_local_memory(
    void* addr, bool update_metadata = true);
```

Unregisters a region registered with `register_transfer_buffer` or `register_local_memory`.

- `addr` — Starting address of the registered region.
- `update_metadata` — Whether to update TE memory registration metadata.
- **Return value** — No payload on success. The call fails if the address is invalid or TE cannot unregister the region.
- **Constraints** — Free the memory only after all related reads and writes finish and unregistration succeeds.

### In-Process API — Writes

Both `put` and `batch_put` report success if an object or replica already exists or if the key has reached its owner limit. Success does not guarantee that the previous value was overwritten or that the Master can already see the new replica location.

The entire batch fails if the key and value counts differ or the write routing policy is invalid. For writes that copy data, the source bytes and views must remain valid throughout the call.

#### P2PClientService::put (registered slices)

```cpp
tl::expected<void, ErrorCode> put(
    const ObjectKey& key, std::vector<Slice>& slices,
    const std::optional<P2PWriteRouteConfig>& config = std::nullopt);
```

Writes one object from slices of memory registered by the application.

- `key` — Nonempty object key.
- `slices` — Nonempty list of slices in the order in which they form the object. The total length must be greater than zero.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — No payload on success.
- **Constraints** — Do not modify the slice list or the underlying data during the call. Forward writes to a peer support only one slice per object.

#### P2PClientService::put (byte views)

```cpp
tl::expected<void, ErrorCode> put(
    const ObjectKey& key, std::span<const std::span<const char>> parts,
    const std::optional<P2PWriteRouteConfig>& config = std::nullopt,
    std::shared_ptr<ClientBufferAllocator> allocator = nullptr);
```

Copies byte ranges into a registered buffer pool and writes them as one object.

- `key` — Nonempty object key.
- `parts` — Read-only byte views in write order. Empty ranges are skipped.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- `allocator` — Buffer pool for this call. Passing `nullptr` selects the service's own pool.
- **Return value** — No payload on success. The write fails if the total length is zero, the length calculation overflows, or the pool cannot accommodate the entire object.
- **Constraints** — Each range must be CPU-readable. Keep the underlying storage and the views valid until the call returns.

#### P2PClientService::batch_put (registered slices)

```cpp
std::vector<tl::expected<void, ErrorCode>> batch_put(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const std::optional<P2PWriteRouteConfig>& config = std::nullopt);
```

Writes multiple objects from slices of memory registered by the application.

- `keys` — Object keys. Results follow the input order.
- `batched_slices` — List of slice groups, one per object. The list must have the same length as `keys`.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — One write status per key. Failure of one entry does not roll back successful writes.
- **Constraints** — Each occurrence of a duplicate key is submitted separately. Completion order is unspecified. Each slice group and its underlying memory must remain valid until the call returns.

#### P2PClientService::batch_put (one range per key)

```cpp
std::vector<tl::expected<void, ErrorCode>> batch_put(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::span<const char>>& values,
    const std::optional<P2PWriteRouteConfig>& config = std::nullopt,
    std::shared_ptr<ClientBufferAllocator> allocator = nullptr);
```

Writes a batch of objects, each from a single contiguous byte range.

- `keys` — Object keys. Results follow the input order.
- `values` — Read-only byte views. The list must have the same length as `keys`.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- `allocator` — Buffer pool for this call. Passing `nullptr` selects the service's own pool.
- **Return value** — One write status per key. Failure of one entry does not roll back successful writes.
- **Constraints** — Duplicate keys use the first value supplied for that key. If buffer preparation fails for any object, the service submits no writes and reports failure for every entry.

#### P2PClientService::batch_put (multiple ranges per key)

```cpp
std::vector<tl::expected<void, ErrorCode>> batch_put(
    const std::vector<ObjectKey>& keys, std::span<const ValueParts> values,
    const std::optional<P2PWriteRouteConfig>& config = std::nullopt);
```

Writes a batch of objects by concatenating each object's ranges in input order.

- `keys` — Object keys. Results follow the input order.
- `values` — A sequence of the same length as `keys`. Each `ValueParts` entry references a group of read-only byte views.
- `config` — Write routing options. `std::nullopt` selects the current runtime write policy.
- **Return value** — One write status per key. Failure of one entry does not roll back successful writes.
- **Constraints** — Uses the service's own buffer pool. Duplicate keys use the last value supplied for that key. If preparation fails for any object, the service submits no writes and reports failure for every entry.

### In-Process API — Reads

Reads prefer local replicas. In `LOCAL_ONLY` and `DEGRADED` modes, reads are restricted to local replicas. A remote read does not automatically create a cached replica on the requester. Keep all destination buffers and their registrations valid until the corresponding transfers complete. With the [optional KVCS cold tier](../../design/store/store-p2p/client/data-manager.md) enabled, an online client can fall back to KVCS after a definitive miss. Cold reads require CPU-accessible memory.

#### P2PClientService::get (allocated buffer)

```cpp
tl::expected<std::shared_ptr<BufferHandle>, ErrorCode> get(
    const std::string& key,
    const std::optional<P2PReadRouteConfig>& config = std::nullopt,
    std::shared_ptr<ClientBufferAllocator> allocator = nullptr);
```

Allocates a buffer and reads the complete object into it.

- `key` — Nonempty object key.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- `allocator` — Buffer pool for this call. Passing `nullptr` selects the service's own pool.
- **Return value** — A `std::shared_ptr<BufferHandle>` holding the object data. The read fails on a miss or if buffer allocation fails.
- **Lifetime** — Use `ptr()` and `size()` to access the data while holding the handle. If the caller supplies an external pool, its backing memory must also remain valid.

#### P2PClientService::get (caller-provided buffers)

```cpp
tl::expected<int64_t, ErrorCode> get(
    const std::string& key, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes,
    const std::optional<P2PReadRouteConfig>& config = std::nullopt);
```

Reads an object into application-provided buffers in order.

- `key` — Nonempty object key.
- `buffers` — Registered destination addresses in the order in which the buffers are filled.
- `sizes` — Destination capacities. The list must have the same length as `buffers`.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- **Return value** — The total number of bytes read. Unused destination space remains unchanged. The read fails if the combined capacity is insufficient or the vector lengths differ.
- **Constraints** — A forward read from a peer can use only one destination buffer per object.

#### P2PClientService::batch_get (allocated buffers)

```cpp
std::vector<tl::expected<std::shared_ptr<BufferHandle>, ErrorCode>>
batch_get(const std::vector<std::string>& keys,
          const std::optional<P2PReadRouteConfig>& config = std::nullopt,
          std::shared_ptr<ClientBufferAllocator> allocator = nullptr);
```

Allocates a separate buffer for each object and reads its data.

- `keys` — Object keys. Results follow the input order.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- `allocator` — Buffer pool for this call. Passing `nullptr` selects the service's own pool.
- **Return value** — One result per key. Each successful entry holds a `std::shared_ptr<BufferHandle>`. A miss affects only the corresponding entry.
- **Lifetime** — Successful results occupy space in the buffer pool until their handles are released.

#### P2PClientService::batch_get (caller-provided buffers)

```cpp
std::vector<tl::expected<int64_t, ErrorCode>> batch_get(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<P2PReadRouteConfig>& config = std::nullopt,
    bool aggregate_same_segment_task = false);
```

Reads each object into a group of registered buffers.

- `keys` — Object keys. Results follow the input order.
- `all_buffers` — One group of registered destination addresses per key. The outer vector must have the same length as `keys`.
- `all_sizes` — Capacity of each destination buffer. Both vector dimensions must match `all_buffers`.
- `config` — Read routing options. `std::nullopt` selects the current runtime read policy.
- `aggregate_same_segment_task` — Reserved. This parameter currently has no effect on execution.
- **Return value** — One result per key. Each successful entry gives the number of bytes read.
- **Constraints** — All entries fail if an outer vector length differs from the key count or if the number of addresses and capacities differs within any group. Insufficient capacity for one object affects only its entry.

### In-Process API — Metadata and Routing

#### P2PClientService::query

```cpp
tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode> query(
    const std::string& object_key, const P2PReadRouteConfig& config = {});
```

Queries replica locations and object size for one key.

- `object_key` — Nonempty object key.
- `config` — Read routing options passed to the Master. Defaults to `P2PReadRouteConfig{}`.
- **Return value** — A vector of `P2PRouteDescriptor` entries on success. The query fails if there is no route record or no eligible candidate.
- **Scope** — A local hit returns only the local descriptor. An online client queries the Master on a local miss.

#### P2PClientService::batch_query

```cpp
std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
batch_query(const std::vector<std::string>& object_keys,
            const P2PReadRouteConfig& config = {});
```

Queries replica locations and object sizes for a batch of keys.

- `object_keys` — Object keys. Results follow the input order.
- `config` — Read routing options passed to the Master. Defaults to `P2PReadRouteConfig{}`.
- **Return value** — One result per key. Each successful entry contains a vector of descriptors.
- **Scope** — An online client sends the entire query directly to the Master. A local replica may be missing from the result until its location is published. In `LOCAL_ONLY` and `DEGRADED` modes, the query checks only local replicas.

#### P2PClientService::is_exist

```cpp
tl::expected<bool, ErrorCode> is_exist(const std::string& key);
```

Checks for a local replica. On a local miss, an online client checks whether the Master has a route for the key. If the Master reports a miss and KVCS is enabled, the client checks KVCS.

- `key` — Nonempty object key.
- **Return value** — On success, `true` indicates that the key exists and `false` indicates a miss. Use `has_value()` to distinguish a failed query from a miss.
- **Constraints** — A route record does not guarantee that the current read policy can select a readable replica.

#### P2PClientService::batch_is_exist

```cpp
std::vector<tl::expected<bool, ErrorCode>> batch_is_exist(
    const std::vector<std::string>& keys);
```

Checks whether each object in a batch exists.

- `keys` — Object keys. Results follow the input order.
- **Return value** — One result per key. Each successful result contains a Boolean indicating whether the key exists. In local-only or degraded mode, a local miss yields `false`.

#### P2PClientService::get_object_size

```cpp
tl::expected<uint64_t, ErrorCode> get_object_size(const std::string& key);
```

Looks up the size locally. On a local miss, an online client asks the Master for a read route and uses the first descriptor's object size. If the Master reports a miss and KVCS is enabled, the client checks KVCS.

- `key` — Object key.
- **Return value** — The size in bytes on success or an error if the object is missing or its size is unavailable.
- **Constraints** — For an object held only in KVCS, a complete multipart object has a manifest with its length. A single value has no such manifest, so the size query fails even when `is_exist` returns `true`.

#### P2PClientService::query_by_regex

```cpp
tl::expected<
    std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
    ErrorCode>
query_by_regex(const std::string& regex);
```

Queries the Master for replica locations of keys that match a regular expression.

- `regex` — ECMAScript regular expression. A substring match is sufficient. An empty expression matches every key.
- **Return value** — A map from keys to vectors of descriptors. Keys with no available locations are omitted. The query fails if the expression is invalid.
- **Constraints** — Available only in the `ONLINE` state.

#### P2PClientService::batch_query_ip

```cpp
tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
batch_query_ip(const std::vector<UUID>& client_ids);
```

Queries the Master for the IP addresses of the specified nodes.

- `client_ids` — List of node IDs to look up.
- **Return value** — A map from node `UUID` values to lists of IP addresses. Missing or unavailable nodes are omitted.
- **Constraints** — Available only in the `ONLINE` state.

### In-Process API — Deletion

In `LOCAL_ONLY` and `DEGRADED` modes, all deletions are local. Cross-node deletion is non-atomic. The caller must prevent concurrent writes and replication of the affected keys. A failure does not roll back completed deletions. Success does not guarantee that the Master has received asynchronous route withdrawals. Deletion leaves any KVCS copies intact.

#### P2PClientService::remove

```cpp
tl::expected<void, ErrorCode> remove(const ObjectKey& key,
                                     bool force = false);
```

Deletes local replicas and replicas on every owner listed in the Master's snapshot.

- `key` — Nonempty object key.
- `force` — Reserved. Both values have the same effect.
- **Return value** — No payload on success. Deletion fails if the key is empty or if the Master has no record of the key and the local node has no replica.

#### P2PClientService::remove_local

```cpp
tl::expected<void, ErrorCode> remove_local(const ObjectKey& key);
```

Deletes the specified key across all storage tiers on this node only.

- `key` — Nonempty object key.
- **Return value** — No payload on success. Deletion fails if the key does not exist locally.

#### P2PClientService::remove_by_regex

```cpp
tl::expected<long, ErrorCode> remove_by_regex(const ObjectKey& str,
                                              bool force = false);
```

Deletes matching keys on registered nodes and the local node, including local keys whose locations have yet to be published.

- `str` — ECMAScript regular expression. A substring match is sufficient. An empty expression matches every key.
- `force` — Reserved. Both values have the same effect.
- **Return value** — The sum of the per-node deletion counts on success. The call fails if the expression is invalid or deletion fails on any node.

#### P2PClientService::remove_all

```cpp
tl::expected<long, ErrorCode> remove_all(bool force = false);
```

Clears the caches on all registered nodes and the local node.

- `force` — Reserved. Both values have the same effect.
- **Return value** — The sum of the per-node counts of distinct keys deleted. A key on two nodes counts twice. A key on multiple tiers of one node counts once. The method returns an error if deletion fails on any node.

#### P2PClientService::remove_all_local

```cpp
tl::expected<long, ErrorCode> remove_all_local();
```

Clears the local cache managed by this service.

- **Return value** — The number of distinct keys deleted locally on success.

### In-Process API — Status and Endpoints

#### P2PClientService::get_health_status

```cpp
std::string get_health_status() const;
```

Queries the current service state. The `ONLINE` state indicates that the service has joined the cluster. In the `LOCAL_ONLY` and `DEGRADED` states, the service handles only local reads and writes.

- **Return value** — One of the strings `INITIALIZING`, `ONLINE`, `LOCAL_ONLY`, `DEGRADED`, `STOPPING`, or `STOPPED`.

#### P2PClientService::get_service_status

```cpp
DummyClientStatus get_service_status() const;
```

Queries the service status reported in Dummy Client heartbeats.

- **Return value** — The `INITIALIZING` and `STOPPED` states map to `DummyClientStatus::DISCONNECTION`. All other states map to `DummyClientStatus::HEALTH`.
- **Constraints** — During `STOPPING`, the service can still return `HEALTH`. This status alone cannot establish whether the service is online or accepting new requests.

#### P2PClientService::get_client_id

```cpp
UUID get_client_id() const;
```

Queries the node ID of this service instance.

- **Return value** — The current node's `UUID`.

#### P2PClientService::local_endpoint

```cpp
std::string local_endpoint() const;
```

Queries the local TE endpoint.

- **Return value** — A string containing the local address and TE port.

#### P2PClientService::get_rpc_port

```cpp
uint16_t get_rpc_port() const;
```

Queries the listening port for peer RPCs.

- **Return value** — The bound port after successful initialization. If `client_rpc_port` is set to `0`, this method returns the port assigned by the system.

#### P2PClientService::is_http_server_enabled

```cpp
bool is_http_server_enabled() const;
```

Checks whether the service holds an HTTP server instance.

- **Return value** — `true` if the instance exists, `false` otherwise. The client can start successfully even if the HTTP listener fails to start during initialization.

#### P2PClientService::get_http_port

```cpp
uint16_t get_http_port() const;
```

Queries the client's HTTP port.

- **Return value** — The bound port once the HTTP listener starts. Returns `0` if HTTP was disabled or the listener failed to start during initialization.
- **Constraints** — The method can still return the previous port after the HTTP server stops.

### In-Process API — Metrics and Configuration

Returned raw pointers and references do not transfer ownership. Their lifetime cannot exceed that of the service instance.

#### P2PClientService::get_metrics

```cpp
P2PClientMetric* get_metrics();
```

Provides access to the client metrics object.

- **Return value** — A `P2PClientMetric*` pointing to the service's metrics object, or `nullptr` if metrics collection is disabled.

#### P2PClientService::get_summary_metrics

```cpp
tl::expected<std::string, ErrorCode> get_summary_metrics();
```

Retrieves a summary of client metrics.

- **Return value** — A summary string on success. The call fails if metrics collection is disabled.

#### P2PClientService::serialize_metrics

```cpp
tl::expected<std::string, ErrorCode> serialize_metrics();
```

Exports client metrics.

- **Return value** — Serialized metrics text on success. The call fails if metrics collection is disabled.

#### P2PClientService::get_runtime_config_store

```cpp
RuntimeConfigStore& get_runtime_config_store();
```

Provides access to the client's runtime configuration.

- **Return value** — A `RuntimeConfigStore&` for querying or updating the default read and write policies. The service owns the configuration store.

#### P2PClientService::get_master_client

```cpp
P2PMasterClient& get_master_client();
```

Provides access to the service's Master RPC client.

- **Return value** — A `P2PMasterClient&` referencing the service's client. This reference does not guarantee a working connection to the Master.

### Type Reference

#### P2PClientConfig

Declared in `client/p2p_client_config.h` and used by `RealClient::setup`, `P2PClientService::create`, and `P2PClientService::init`. The header `client/p2p_client_config_builder.h` defines `P2PClientConfigBuilder`, which builds a configuration from individual arguments or a string map. The table lists the main fields that affect API calls.

| Field | Description |
| --- | --- |
| `local_hostname`, `metadata_connstring`, `protocol` | Local address, metadata connection string, and transport protocol for the Transfer Engine (TE). |
| `transfer_engine` | Optional engine that the caller has already initialized. Keep it available for the lifetime of the service. |
| `master_server_entry`, `start_local_only` | Master endpoint and local-only startup flag. With `start_local_only = true`, startup skips Master discovery and registration. |
| `client_rpc_port` | Peer RPC port. Defaults to `12345`. A value of `0` lets the system assign a port. |
| `ipc_socket_path` | Name of the Unix domain socket used for local shared memory registration. |
| `tiered_backend_config` | JSON configuration object for local storage tiers. The `tiers` array must be nonempty. |
| `local_buffer_size` | Size of the service's read and write buffer pool, independent of storage tier capacity. With a value of `0`, `P2PClientService` still creates and registers a 64 MiB pool. |
| `local_transfer_mode` | Local transfer mode, either `LocalTransferMode::TE` or `LocalTransferMode::MEMCPY`. |
| `transfer_direction_mode` | Cross-node transfer direction. Defaults to `TransferDirectionMode::REVERSE`. The caller can select `TransferDirectionMode::FORWARD` at initialization. |
| `runtime_config_json` | JSON configuration object for the default runtime read and write policies. |

#### DummyClientConfig

Declared in `client/p2p_client_config.h`. These fields apply when a `DummyClient` connects to a Real Client service on the same host.

| Field | Description |
| --- | --- |
| `real_client_addr` | Loopback address and port of the main Dummy RPC listener. The port defaults to `50052`. In the multi-argument overload of `RealClient::setup`, the `rpc_port` parameter sets this port. |
| `dummy_heartbeat_rpc_port` | Dummy heartbeat port. It must match the Real Client setting. Set to `0` to share the main Dummy RPC listener. |
| `ipc_socket_path` | Unix domain socket name. It must match the Real Client setting. |
| `local_buffer_size` | Size of the shared buffer pool for byte-oriented RPCs. A value of `0` skips creation of this pool. |
| `mem_pool_size` | Configured memory pool size. The current implementation of `DummyClient::setup` does not use this field to allocate the buffer pool for byte-oriented RPCs. |

#### ObjectKey, UUID, and Slice

```cpp
using ObjectKey = std::string;
using UUID = std::pair<uint64_t, uint64_t>;

struct Slice {
    void* ptr{nullptr};
    size_t size{0};
};
```

In `common/types.h`, `Slice` describes a contiguous region of memory without owning it. If `size` is greater than zero, `ptr` must be valid. The sum of the slice lengths must fit in `size_t`.

#### P2PClientService::ValueParts

```cpp
using ValueParts = std::span<const std::span<const char>>;
```

A sequence of byte views for a single object in the segmented `batch_put` overload. Both the views and the referenced bytes must remain valid until the call returns.

#### BufferHandle and ClientBufferAllocator

Declared in `client_buffer.h`. A `BufferHandle` is move-only. Its `ptr()` method returns the data address, and `size()` returns the number of valid bytes. The allocation returns to the pool when the last shared pointer to the handle is released.

A `ClientBufferAllocator` can manage memory it owns or memory supplied by the application. A caller that passes an explicit allocator must ensure the backing region is registered. The application retains ownership of external memory and must keep it valid for the lifetime of all associated handles and transfers.

#### P2PRouteDescriptor

```cpp
struct P2PRouteDescriptor {
    UUID client_id{0, 0};
    UUID segment_id{0, 0};
    std::string ip_address;
    uint16_t rpc_port{0};
    uint64_t object_size{0};
};
```

- `client_id`, `segment_id` — Together, these IDs identify a replica location. A segment ID is unique only within its node.
- `ip_address`, `rpc_port` — Peer RPC address and port of the storage node.
- `object_size` — Size of the complete object in bytes.

#### RemoteBufferDesc

```cpp
struct RemoteBufferDesc {
    std::string segment_endpoint;
    uintptr_t addr;
    uint64_t size;
};
```

- `segment_endpoint` — Nonempty TE endpoint name.
- `addr` — Nonzero address of the buffer in the process that owns the endpoint. Other processes cannot dereference it directly.
- `size` — Number of bytes to transfer. Must be greater than zero.

#### P2PReadRouteConfig

The Master applies the read policy when selecting routes. Local hits and routes retrieved from the per-key cache bypass the current request's filters. When the caller omits the policy, `query` and `batch_query` use `P2PReadRouteConfig{}`. For read methods with an optional policy parameter of type `std::optional`, passing `std::nullopt` selects the runtime default.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `max_candidates` | `size_t` | `0` | Maximum number of candidate nodes. A value of `0` returns all eligible nodes. Each node contributes only its highest-priority eligible segment. |
| `tag_filters` | `std::vector<std::string>` | Empty | Excludes segments with any of the listed tags. |
| `priority_limit` | `int` | `0` | Excludes segments with a priority below this threshold. |

#### P2PWriteRouteConfig

Passing `P2PWriteRouteConfig{}` explicitly selects the struct defaults. Passing `std::nullopt` selects the runtime defaults. In `LOCAL_ONLY` and `DEGRADED` modes, writes that pass parameter validation are restricted to the local node.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `max_candidates` | `size_t` | `2` | Maximum number of candidate nodes to try. A value of `0` allows all candidates. This field does not set the replica count. |
| `strategy` | `P2PClientSelectionStrategy` | `RANDOM` | Node selection strategy. Valid values are `RANDOM`, `ORDERED`, and `CAPACITY_PRIORITY`. |
| `remote_weight` | `double` | `0.5` | Weight for remote nodes, from 0 to 1. When the service is online, `0` forces a local write and `1` restricts selection to remote nodes. |
| `local_write_waterline` | `double` | `0.5` | Local write threshold, from 0 to 1. When `0 < remote_weight < 1`, the service writes locally if local utilization is below this threshold. |
| `top_tier_only` | `bool` | `true` | Counts capacity only in the highest-priority eligible tiers. With `false`, capacity is summed across all eligible tiers. |
| `early_return` | `bool` | `true` | Allows the Master to stop searching as soon as it reaches the configured candidate limit. |
| `tag_filters` | `std::vector<std::string>` | Empty | Excludes segments with any of the listed tags from capacity calculations. |
| `priority_limit` | `int` | `0` | Excludes segments with a priority below this threshold from capacity calculations. |

The write fails validation if `remote_weight` and `local_write_waterline` are both `0` or both `1`.
