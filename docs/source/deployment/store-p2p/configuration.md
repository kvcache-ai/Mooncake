# Store-P2P Configuration Reference

The Master manages cluster membership and routing. A Real Client handles reads,
writes, peer transfers, and local storage tiers. Multiple Dummy Clients can
share one Real Client on the same host. Configure storage tiers and default
routing policies once on that Real Client.

## 1. Configuration Sources and Precedence

The Master configuration file, tier configuration, and runtime configuration
are separate inputs. Each has its own loading and override rules.

| Component or setting | Where to configure it | When it takes effect |
| --- | --- | --- |
| Master and Master high availability | `--config_path` and other `mooncake_p2p_master` options | At startup. Explicit command-line options override file settings. Omitted settings use built-in defaults. |
| Real Client | `mooncake_p2p_client` options for a standalone process. In Python, use `setup(config)` or `setup_p2p_real_client`. | During initialization. See Section 3.1 for standalone options and defaults. |
| Dummy Client | `setup_dummy` in Python | When connecting to the Real Client on the same host. Match its request address and heartbeat port as described in Section 3.1. |
| Tiered storage | `--tiered_backend_config` or a Python setup argument | At startup. The Real Client loads one JSON object and applies the defaults and inheritance rules in Section 3.2. |
| Runtime configuration | `--runtime_config`, the Python `runtime_config` argument, `MC_RUNTIME_CONFIG`, or the HTTP configuration endpoints | The Real Client selects one source at startup. You can update individual fields at runtime or supply a policy for a single request. See Section 5. |

### 1.1 Configuration Files and Examples

The source tree contains five sample files under `mooncake-store-p2p/conf/`.
CMake installs them in `share/mooncake/p2p/conf/` under the installation
prefix. Relative paths start at **the process's current working directory**.
Pass an explicit path when starting from another directory.

| File | Contents and use |
| --- | --- |
| {download}`p2p_master.json <../../../../mooncake-store-p2p/conf/p2p_master.json>` | Master settings in JSON. Pass the path to `--config_path`. |
| {download}`p2p_master.yaml <../../../../mooncake-store-p2p/conf/p2p_master.yaml>` | The same Master settings in YAML. Choose either the JSON or the YAML file. |
| {download}`data_manager.json <../../../../mooncake-store-p2p/conf/data_manager.json>` | The default tier configuration. It defines one DRAM tier with capacity `"100GB"` and priority `10`. |
| {download}`data_manager_full_example.json <../../../../mooncake-store-p2p/conf/data_manager_full_example.json>` | One DRAM tier with two arenas, one SSD tier with two files, and optional tuning settings. Adjust capacities, NUMA placement, and file paths before use. |
| {download}`p2p_runtime_config.json <../../../../mooncake-store-p2p/conf/p2p_runtime_config.json>` | Read and write defaults and the startup switch `kvcs_enabled` for a Real Client. Specify this file explicitly to load it at startup. |

### 1.2 Reading the Parameter Tables

- **Defaults** apply when you omit a setting at the specified entry point. The tables identify example values, derived values, and required arguments separately. The meaning of `0` depends on the setting.
- **Sizes** are in bytes. Fields that accept size strings use binary multiples. For example, `"64MB"` means 64 MiB and `"1TB"` means 1 TiB. Pass a byte count to integer-only size arguments. Allocator nodes, queue entries, and threads are counts.
- **Durations** use the units shown in each table. The suffix `_ms` means milliseconds. Both `_sec` and `_seconds` mean seconds. The CLI options `--client_ttl` and `--client_crashed_ttl` also use seconds.
- **Ports** are integers from 0 through 65535. For a fixed port, choose an unused nonzero value. Depending on the option, `0` shares a listener, selects a port automatically, or disables a service.
- **Formats** depend on the input. The Master accepts `.json`, `.yaml`, and `.yml` files. The Real Client accepts a JSON file path or an inline JSON object for tier and runtime settings. It treats a string whose first non-whitespace character is `{` as inline JSON.

## 2. Master

Use top-level keys in the Master configuration file. For most keys, add
`--` to the key name to get the command-line option. Section 2.2 lists the
two timeout options whose names differ. The CLI-only option `--config_path`
defaults to an empty string, which skips file loading. See Section 4 for
Master high availability.

### 2.1 RPC and HTTP Services

| Parameter | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `rpc_address` | `0.0.0.0` | Address | Master RPC bind address. For primary discovery, use an address that Real Clients can reach. |
| `rpc_interface` | Empty | Interface name | When set, the interface's IPv4 address overrides the final `rpc_address` value. Startup fails if address resolution fails. |
| `rpc_port` | `50051` | Port | Main Master RPC port. Include it in the Master address for direct connections. |
| `rpc_thread_num` | `4` | Threads | Threads serving the main RPC listener. |
| `rpc_conn_timeout_seconds` | `0` | Seconds | RPC connection timeout. `0` disables the timeout. |
| `rpc_enable_tcp_no_delay` | `true` | Boolean | Enable `TCP_NODELAY` on TCP connections. |
| `heartbeat_rpc_port` | `0` | Port | `0` shares the main RPC port. For a dedicated heartbeat listener, set a nonzero port on both the Master and the Real Client. See Section 3.1. |
| `heartbeat_rpc_thread_num` | `1` | Threads | Threads serving the dedicated heartbeat listener. The listener uses at least one thread. |
| `metrics_host` | `0.0.0.0` | Address | Bind address for the Master's HTTP metrics and administration endpoints. |
| `metrics_port` | `9003` | Port | Master HTTP port. Assign different HTTP ports to the Master and Real Client when they share a host. |
| `enable_metric_reporting` | `true` | Boolean | Log Master metrics periodically. Setting this to `false` leaves the HTTP administration endpoints available. |

### 2.2 Membership Timeouts and Owners per Key

| File key / CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `cluster_id` | `mooncake_cluster` | String | Cluster identifier. The Master and Real Clients must use the same ID for primary discovery. |
| `client_live_ttl_sec` / `--client_ttl` | `10` | Seconds | Time since the last heartbeat before the Master marks the node as disconnected and excludes it from read and write candidates. Both Master examples set this to `60`. |
| `client_crashed_ttl_sec` / `--client_crashed_ttl` | 3 × live timeout | Seconds | Time since the same heartbeat before the Master declares the node failed and removes its metadata. Omit this setting or use `-1` to derive it from the effective live timeout. Any other value must be at least the live timeout. |
| `max_client_per_key` | `1` | Nodes | Maximum number of distinct Real Clients that can own a key. `0` removes the limit. Copies on several tiers of one node count as one owner. Raising the limit does not create replicas. |

**Example 1. Override a timeout on the command line**

From the component directory, load `conf/p2p_master.yaml` and set the live
timeout to 20 seconds.

```bash
mooncake_p2p_master --config_path=conf/p2p_master.yaml --client_ttl=20
```

With no file or overrides, the live and failure timeouts are 10 and 30
seconds. Loading the sample alone gives 60 and 180 seconds. The command
above gives **20 and 60 seconds**. Both timers start at the last heartbeat,
so a disconnected node has about 40 seconds left to reestablish contact.

## 3. Client

### 3.1 Real Client and Dummy Client Configuration

Run `mooncake_p2p_client` to start a standalone Real Client. It connects to
the Master at `--master_server_address`, accepts requests from other Real
Clients on `--client_rpc_port`, and serves Dummy Clients on the same host
on `--port`.

The **defaults** in the CLI tables are those of `mooncake_p2p_client`.
Where the default is `0`, check the description for the effective port,
size, or duration. For in-process setup, see the [Store-P2P Python API](../../api-reference/python/store-p2p.md).
For C++ integration from source, see the [Store-P2P C++ API](../../api-reference/cpp/store-p2p.md).

#### Real Client Startup Options and Configuration Sources

| CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `--master_server_address` | `127.0.0.1:50051` | Address or discovery URI | For a direct connection, specify the Master's main RPC address. For primary discovery, use an `etcd://` or `redis://` URI. See Section 4.1. |
| `--redis_cluster_id` | `mooncake_cluster` | String | Cluster ID for both etcd and Redis discovery. Match the Master's `cluster_id`. |
| `--p2p_start_local_only` | `false` | Boolean | Set to `true` to serve local requests without Master discovery, registration, or heartbeats. To join later via `POST /register`, provide a valid Master address and enable the HTTP server. |
| `--tiered_backend_config` | `conf/data_manager.json` | Path or inline JSON | Configure the local storage tiers managed by DataManager. Relative paths start at the current working directory. See Section 3.2. |
| `--runtime_config` | Empty | Path or inline JSON | Initial runtime settings. If empty, the Real Client reads `MC_RUNTIME_CONFIG`. See Section 5. |

For Redis discovery, use `--redis_username`, `--redis_password`, and
`--redis_db_index` for authentication and database selection. Use
`--redis_master_view_ttl_sec` and `--redis_heartbeat_interval_sec` for
the primary lease settings. Section 4.2 lists the defaults and constraints.

#### Peer Communication and Data Transfers

| CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `--host` | `0.0.0.0` | Host address | Local Transfer Engine (TE) endpoint, optionally including a port. For a multi-host deployment, specify a local address that peers can reach. TE selects a port automatically if you omit it or set it to `0`. |
| `--metadata_server` | `http://127.0.0.1:8080/metadata` | Connection string | Metadata service address for TE. Configure the Master's RPC address separately with `--master_server_address`. |
| `--client_rpc_port` | `12345` | Port | Peer RPC port for requests between Real Clients. With `0`, the system assigns a port and the Real Client publishes the bound port to the Master. |
| `--rpc_thread_num` | `16` | Threads | Peer RPC service threads. Use `--threads` for the threads that serve local Dummy Clients. |
| `--protocol` | `tcp` | String | TE data transfer protocol. Choose `tcp`, `rdma`, or `ascend` according to your build and hardware. |
| `--device_names` | Empty | Comma-separated names | Required for RDMA when automatic device discovery is off. With TENT, select devices through TENT configuration. |
| `--p2p_local_transfer_mode` | `te` | String | Use `te` or CPU-based `memcpy` for local reads and writes. |
| `--p2p_transfer_direction_mode` | `reverse` | String | Cross-node transfer direction. In `reverse` mode the storage node initiates the TE transfer. In `forward` mode the requester initiates it. Set at startup only. |

#### Local Service and Heartbeat Ports

A Real Client sends heartbeats to the Master and receives heartbeats from
Dummy Clients on the same host. Each connection can use its request port
for heartbeats or a separate heartbeat port.

| CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `--heartbeat_rpc_port` | `0` | Port | Destination port for heartbeats to the Master. Match the Master's option of the same name. `0` uses the Master's main RPC port. |
| `--heartbeat_rpc_timeout_ms` | `1000` | Milliseconds | Timeout for connecting to the Master's heartbeat service and waiting for a response. Must be positive. |
| `--port` | `50052` | Port | Port on `127.0.0.1` where the Real Client accepts requests from Dummy Clients. |
| `--threads` | `1` | Threads | Threads that handle requests from Dummy Clients. |
| `--dummy_heartbeat_rpc_port` | `0` | Port | Port for incoming Dummy Client heartbeats. `0` shares `--port`. For a separate listener on `127.0.0.1`, choose a nonzero port different from `--port`. |

**Example 2. Assign separate ports to both heartbeat connections**

| Direction | Request port | Receiver | Sender |
| --- | --- | --- | --- |
| Real Client → Master | `50051` | Set `--heartbeat_rpc_port=50061` on the Master. | Set `--heartbeat_rpc_port=50061` on the Real Client. |
| Dummy Client → Real Client | `50052` | Set `--dummy_heartbeat_rpc_port=50062` on the Real Client. | Pass `dummy_heartbeat_rpc_port=50062` to `setup_dummy`. |

The request ports stay the same. If the Master and Real Client disagree
on whether to use a separate heartbeat port, the connection fails.
Each side independently determines whether the other is available.

- A Real Client normally waits one second between heartbeat attempts. With a direct connection or etcd discovery, it treats the Master as unreachable after 10 consecutive failures. With Redis discovery, the threshold depends on the primary lease duration. It defaults to four consecutive failures, with a minimum of two. The Master tracks the two timeouts in Section 2.2 separately.
- A Dummy Client normally waits one second after each successful heartbeat. After 30 seconds without a heartbeat, the Real Client considers that Dummy Client inactive and removes its shared memory mappings.

#### Local Buffers, Workers, and Key Leases

| CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `--local_buffer_size` | `0` | Bytes or size string | Size of the Real Client's local transfer buffer pool. `0` selects a 64 MiB pool. |
| `--local_io_worker_num` | `32` | Threads | Workers for local I/O with TE or `memcpy`. With `0`, work starts when the caller waits for the task. |
| `--te_async_poll_worker_num` | `32` | Threads | Workers that poll asynchronous TE batches. With `0`, the calling thread waits synchronously for TE. |
| `--business_coro_worker_num` | `32` | Threads | Workers for request-handling coroutines, separate from TE polling. `0` uses the hardware concurrency, with at least one worker. |
| `--p2p_key_lease_duration_ms` | `0` | Milliseconds | Maximum lease duration for a write reservation or a block pinned for reading. `0` selects the built-in duration of 5000 ms. |
| `--p2p_key_lease_scan_interval_ms` | `0` | Milliseconds | Interval between background scans for expired key leases. `0` selects the built-in interval of 1000 ms. |

#### Route Cache, Replica Updates, and HTTP Service

| CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `--route_cache_max_memory` | `0` | Bytes or size string | Route cache memory limit. The Real Client creates a cache only when this limit and `--route_cache_ttl_ms` both exceed `0`. |
| `--route_cache_ttl_ms` | `60000` | Milliseconds | Lifetime of a cached route. `0` disables the cache. |
| `--async_sender_thread_count` | `4` | Threads | Threads that report replica location changes asynchronously. `0` switches to synchronous RPCs. |
| `--async_max_batch_size` | `2000` | Operations | Maximum operations per batch. Use a positive value for asynchronous updates. |
| `--async_route_queue_size` | `0` | Operations | Total queue capacity. The Real Client reserves at least one batch per sender thread, then divides capacity equally among threads, rounding down. The defaults give each thread 2000 slots. |
| `--enable_http_server` | `true` | Boolean | Enable the Real Client HTTP server for administration, runtime configuration, and data access. |
| `--http_port` | `9003` | Port | HTTP port. The Real Client can continue running without HTTP endpoints if it fails to bind this port. |
| `--enable_client_metric_collection` | `true` | Boolean | Collect Real Client metrics. Setting this to `false` also makes `/metrics` unavailable. |
| `--metric_report_interval_seconds` | `60` | Seconds | Interval between periodic metrics reports. `0` stops periodic reporting without disabling collection. |

#### Connecting a Dummy Client

Python applications call `store.setup_dummy(...)` to connect to
`mooncake_p2p_client` on the same host. Specify the request address with
`server_address`. No separate IPC address is required.

| Python argument | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `server_address` | Required | `host:port` | Use the Real Client's `--port`, for example `127.0.0.1:50052`. Keep this request port even when heartbeats have a dedicated port. |
| `dummy_heartbeat_rpc_port` | `0` | Port | Match the Real Client's `--dummy_heartbeat_rpc_port`. When both values are `0`, heartbeats share the request port. |
| `local_buffer_size` | Required | Bytes | A positive value allocates shared memory and registers it with the Real Client via IPC. `0` skips this allocation. |
| `mem_pool_size` | Required | Bytes | You can pass `0`. This argument does not preallocate memory. Use `local_buffer_size` to request a shared buffer. |

#### Environment Variables for Client Initialization

| Environment variable | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `MC_MS_AUTO_DISC` | Depends on protocol and devices | `0` or `1` | When a new TE uses RDMA without a device list, it enables discovery by default. Set `0` to disable or `1` to enable. TENT manages its own devices. |
| `MC_MS_FILTERS` | Unset | Comma-separated list | Allowlist for automatic device discovery. Ignored when discovery is off. |
| `MC_RPC_PROTOCOL` | Unset | String | Set to `rdma` to select RDMA for the main Master RPC server, RPC clients connecting to the Master, and outbound peer RPCs. The TE data transfer protocol is set separately with `--protocol`. |
| `MC_ASCEND_ENABLE_USE_FABRIC_MEM` | Unset | String | When creating an Ascend TE, a nonempty value takes precedence over `ASCEND_ENABLE_USE_FABRIC_MEM`. Values of `0`, `false`, `off`, or `no` leave Fabric memory disabled at this step. |
| `MC_STORE_CLIENT_MIN_PORT` / `MC_STORE_CLIENT_MAX_PORT` | `12300` / `14300` | Port | Port range for automatic selection when creating a TE. The lower bound must not exceed the upper bound. Both endpoints must be within 1024–65535 and outside 32768–60999. Invalid bounds restore the default range. |
| `MC_STORE_CLIENT_SETUP_RETRIES` | `20` | Count | Total attempts to create a TE with automatic port selection. An explicit port allows one attempt. |
| `MC_STORE_USE_HUGEPAGE` | Unset | Presence flag | Set this variable to use huge pages for Dummy Client shared memory and eligible Real Client local buffers. Unset it to disable huge pages. Even `0` enables them. |
| `MC_STORE_HUGEPAGE_SIZE` | `2MB` | Size | Choose `2MB`, `512MB`, or `1GB` when huge pages are enabled. Unsupported values fall back to `2MB`. |
| `MC_SHM_PREFAULT_THREADS` | `0` | Threads | Threads to prefault regular-page shared memory regions of at least 64 MiB. The limit is 32 threads. `0` uses the default mapping behavior. |
| `MOONCAKE_UDS_LISTEN_BACKLOG` | `128` | Connections | Backlog of pending connections on the Real Client's IPC socket. Invalid or nonpositive values fall back to `128`. |
| `MC_STORE_CLUSTER_ID` | Unset | String | Add a `cluster_id` label to metrics. Use the cluster ID settings in Section 4 for Master election and client discovery. |

(store-p2p-tiered-storage)=
### 3.2 Tiered Storage Configuration

At startup the Real Client passes one JSON object to DataManager. Each
element of `tiers[]` defines one logical storage tier. The Real Client
registers each tier with the Master as one segment. Adding physical targets
to a tier leaves the segment count unchanged.

#### Configuration Sources and a Minimal Example

| Entry point | Parameter | If omitted |
| --- | --- | --- |
| `mooncake_p2p_client` | `--tiered_backend_config` | Reads `conf/data_manager.json`. |
| Python `setup(config)` or `setup_p2p_real_client(config)` | Dictionary key `tiered_backend_config` | Reads `conf/data_manager.json`. |
| Python `setup_p2p_real_client` with explicit arguments | `tiered_backend_config_json` | Required. You can pass `conf/data_manager.json` explicitly. |

With Python `setup(config)`, the tier configuration can be a nested
dictionary, JSON text, or a file path. When calling `setup_p2p_real_client`
directly, supply the tier configuration as JSON text or a file path.
Use `json.dumps` to encode a nested dictionary first.

The Real Client loads only the selected configuration. It never merges the
default file with the full example. Omitted optional fields follow the
rules below. The `"100GB"` capacity comes from the default file. Specify
capacities when defining your own tiers.

This example uses a 16 GiB DRAM tier for writes and a 1 TiB SSD tier for
cold blocks offloaded from DRAM. Ordinary writes require a directly
addressable tier. If allocation in DRAM fails, the write does not fall back
to writing directly to SSD.

```json
{
    "tiers": [
        {
            "type": "DRAM",
            "capacity": "16GB",
            "priority": 100
        },
        {
            "type": "SSD",
            "capacity": "1TB",
            "priority": 10
        }
    ]
}
```

The example omits `file_path` on the SSD tier. Before startup, set
`MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` to a dedicated writable directory.
The Real Client generates a file name there using the tier UUID.
**If the environment variable is also unset or empty, Real Client
initialization fails.** There is no default SSD directory. The client
cannot continue by skipping the SSD tier.

Alternatively, set a nonempty `file_path` on the SSD tier. This removes the
need for the environment variable. An explicit `"file_path": ""` fails
validation even if the environment variable is set.

**Use a dedicated file for each SSD target.** At startup, the client
resizes the file to the configured capacity and starts with an empty
index. Keep existing data files separate.

Paths in the tables below start at the JSON root. Objects such as
`migration` and `events` sit alongside `tiers` and load at startup. Use
JSON integers for counts, `true` or `false` for booleans, nonnegative
integer milliseconds for durations, and integer byte counts or size
strings for capacities. If validation fails because of a type error,
an out-of-range value, or an invalid combination of settings, the Real
Client cannot initialize.

#### Logical Tiers and Physical Targets

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `tiers` | Required | Nonempty array | Each entry has its own UUID, segment, block index, and eviction order. Entries of the same type remain separate tiers. |
| `tiers[].type` | Required | String | Use `DRAM` for memory pools. For file-backed pools, use `SSD` or `NVME`. Use the uppercase names shown. |
| `tiers[].priority` | `0` | Integer | Higher values give the tier higher access priority. The Master also uses this value when filtering candidate segments. |
| `tiers[].tags` | `[]` | Array of strings | Tags reported with the segment. Read and write policies can exclude segments by tag. |
| `tiers[].capacity` | Required for a single target | Bytes | Without a target array, capacity must be greater than `0`. With an array, omit the tier capacity or set it to the sum of the target capacities. Overflowing sums fail validation. |
| `tiers[].arenas` | Omitted | Nonempty array | DRAM only. Each arena describes a contiguous memory region with its own offset allocator. |
| `tiers[].devices` | Omitted | Nonempty array | SSD or NVME only. Each element describes a physical target with a separate file path. |

For a single target, omit the array and set the physical properties
directly on the `tiers[]` entry. With an array, each target inherits
the physical settings of its tier and can override them individually.
Capacity and file paths follow the special rules in the table below.

| Target field | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `capacity` | Required per target | Bytes | Specify a positive capacity for each `arenas[]` or `devices[]` entry. Targets never inherit the tier's capacity. |
| `alignment` | `64` for DRAM, `4096` for SSD | Bytes | Must be a positive power of two. The pool reports the strictest alignment among its targets. |
| `numa_node` | Unspecified | Nonnegative integer or `null` | DRAM only. Set this to `null` on an arena to clear an inherited NUMA node. |
| `file_path` | No fixed path | File path | Without `devices`, you can omit this field and set `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` instead. With `devices[]`, specify a distinct, nonempty path on each entry. The environment variable has no effect and a tier-level `file_path` is invalid. Duplicate paths, including symlinks or hard links to the same existing file, fail validation. |
| `fsync_on_commit` | `false` | Boolean | SSD only. Set to `true` to synchronize file data to the storage device before commit. The index still starts empty after a restart. |
| `allocator_init_capacity` | `131072` | Metadata nodes | Metadata nodes initially constructed by each target's allocator. Must be at least `1` and at most the maximum node count. |
| `allocator_max_capacity` | `1048576` | Metadata nodes | Maximum nodes per allocator. This value also determines the initial memory reservation. The valid range is `[2, 4294967295)`. |

The pool rotates allocations across targets and tries other targets on
`NO_AVAILABLE_HANDLE`. The pool does not evict blocks on its own. All
targets in a logical tier share that tier's reclaim policy. The placement
policy does not rotate allocations or retry them across separate tiers
with the same priority.

Allocator budgets apply per target. Nodes track both allocated and free
ranges, so the node count does not directly determine how many keys a
target can store. Lowering `allocator_init_capacity` reduces initialization
work but leaves the memory reservation set by `allocator_max_capacity`
unchanged.

On a typical ABI, each node and its free-list entry together take about
32 bytes. In the full example, each of the two SSD targets has a budget
of `16777216` nodes. Each allocator reserves about 512 MiB, or about
1 GiB in total before other metadata costs.

#### Global Settings and Per-Tier Overrides

| Setting | Override rule | Example |
| --- | --- | --- |
| `block_index` | `tiers[].block_index` overrides individual fields of the global configuration. | If the global shard count is `128` and a tier sets only `type`, that tier still uses 128 shards. |
| `allocation_failure` | A tier that omits this object inherits the global policy. Supplying the object replaces the entire policy. Omitted fields in the replacement take their built-in defaults. | If the global round limit is `2` and a tier sets only `evict_timeout_ms`, that tier uses the built-in limit of `1` round. |
| `movement.offload_high_watermark` | `tiers[].placement_policy.offload_high_watermark` overrides the offload threshold for that tier. | The full example sets the global threshold to `0.90` and the DRAM threshold to `0.85`. Offload from DRAM becomes eligible at 85% utilization. |

The Real Client options in Section 3.1 control local transfer mode, local
I/O workers, TE polling workers, request-handling coroutines, and key
lease timing. The tier configuration controls movement workers and lease
table sharding separately.

#### Indexes, Registration, and Leases

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `block_index.type` | `tinylfu_lru` | String | Eviction ordering for the block index. Choose `lru`, `multi_lru`, or `tinylfu_lru`. |
| `block_index.shard_count` | `64` | Shards | Block index shards per logical tier. Must be positive. |
| `block_index.max_load_factor` | `0.875` | Ratio | Maximum index load factor, in `(0, 1]`. |
| `block_index.max_victim_candidates` | `256` | Candidates | Maximum candidates considered when selecting blocks to evict. Must be positive. |
| `block_index.sketch_capacity` | `0` | Count | Capacity of the frequency sketch. With `0`, DataManager derives the size from tier capacity. |
| `block_index.band_warm_threshold` | `0` selects `3` | Frequency | Threshold for the warm band. |
| `block_index.band_hot_threshold` | `0` selects `8` | Frequency | Threshold for the hot band. |
| `block_index.band_veryhot_threshold` | `0` selects `15` | Frequency | Threshold for the very-hot band. Set any threshold to `0` to use its built-in value. The effective thresholds must increase strictly. |
| `block_registry.shard_count` | `64` | Shards | Block registry shards. Must be positive. |
| `lease_shard_count` | `64` | Shards | Key lease table shards. Must be positive. |
| `max_registration_retry` | `8` | Count | Maximum retries if a block is deregistered while the client is acquiring access to it. Must be positive. |
| `stop_drain_timeout_ms` | `5000` | Milliseconds | Initial wait for outstanding tasks at shutdown. Must be positive. After the timeout, the client cancels deferred tasks and waits for I/O already in progress to finish. |
| `register_tiers_with_transfer_engine` | `true` | Boolean | Register DRAM with TE. Cross-node transfers require registration. Set this to `false` only if the node will serve local requests exclusively. |

#### Allocation Failures and Reclamation

When a pool returns `NO_AVAILABLE_HANDLE`, DataManager uses the current
tier's policy to reclaim space and retry allocation. File I/O and
parameter errors do not trigger reclamation.

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `allocation_failure.try_evict` | `true` | Boolean | Allow synchronous eviction before retrying allocation. Setting this to `false` disables the following three settings. |
| `allocation_failure.max_evict_rounds` | `1` | Rounds | Maximum reclaim rounds. Use 1–8 when eviction is enabled. |
| `allocation_failure.evict_timeout_ms` | `50` | Milliseconds | Time budget shared by all reclaim rounds. Use 1–1000 when eviction is enabled. |
| `allocation_failure.reclaim_margin_bytes` | `0` | Bytes | Additional bytes to try to reclaim beyond the size of the pending allocation. |

#### Events and Tier Placement

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `events.shard_count` | `8` | Shards | Event queue shards. Must be positive. |
| `events.event_queue_capacity` | `4096` | Slots | Capacity of each event queue. Must be positive. |
| `events.lifecycle_reserve` | `64` | Slots | Slots reserved for lifecycle events in each queue, capped at one quarter of the queue capacity. `0` disables the reservation. |
| `events.movement_worker_count` | `2` | Threads | Workers that process migration and eviction tasks. Must be positive. |
| `tier_placement.type` | `nearest_neighbour` | String | The only supported policy. It selects a destination from eligible neighboring tiers. |
| `tier_placement.max_destination_usage` | `0.95` | Ratio | Normally skip a destination at or above this utilization. The valid range is `(0, 1]`. |
| `tier_placement.onboard_keeps_source` | `true` | Boolean | Keep the copy on the slower tier when promoting a hot block. Currently only `true` is valid. |
| `tier_placement.lowest_priority_tier_full_policy` | `retain` | String | With `retain`, the lowest-priority tier keeps its blocks and stops accepting offloads at the destination threshold. With `evict_coldest`, it continues accepting offloads and can evict cold blocks when allocation runs out of space. |
| `movement.offload_high_watermark` | `0.9` | Ratio | Source utilization at which offload becomes eligible, in `(0, 1)`. Tiers inherit this value unless they override it. |
| `movement.onboard_min_read_heat` | `8.0` | Nonnegative number | Minimum read heat for promotion to a faster tier. `0` disables promotion. |
| `movement.movement_deadline_ms` | `30000` | Milliseconds | Time budget for one movement command. Must be positive. |

The full example selects `evict_coldest`. This policy requires
`allocation_failure.try_evict` to be enabled on **every tier tied for the
lowest priority**. Otherwise, validation fails. Reaching the utilization
threshold alone does not trigger immediate eviction.

#### Migration Batches, Concurrency, and Copies

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `migration.max_batch_items` | `16` | Requests | Maximum requests per batch. Must be positive. |
| `migration.max_batch_bytes` | 64 MiB | Bytes | Byte threshold for forming or submitting a batch. Must be positive. A block is never split, so the last item can put the batch over this threshold. |
| `migration.max_batch_delay_ms` | `20` | Milliseconds | Maximum batching delay from the arrival of the oldest queued request. Must be positive. |
| `migration.max_inflight_per_route` | `2` | Batches | Maximum concurrent batches on one migration route. Must be positive. |
| `migration.max_inflight_per_device` | `4` | Batches | Maximum concurrent batches targeting a single logical tier. Must be positive. All SSD files in that tier share the limit. |
| `migration.retry_limit` | `2` | Count | Maximum retries per request for transient failures. `0` disables retries. |
| `migration.retry_backoff_ms` | `50` | Milliseconds | Delay between attempts. `0` is allowed. |
| `migration.max_queued_requests` | `8192` | Requests | Total queued requests across all migration routes. `0` removes the limit. |
| `copier.staging_buffer_bytes` | 4 MiB | Bytes | Staging buffer size and maximum chunk size for staged reads and writes. `0` selects the built-in size. |
| `copier.copy_timeout_ms` | `0` | Milliseconds | Time budget for one local copy. `0` imposes no additional limit. A caller-supplied deadline still applies. |

The worker count in `events.movement_worker_count` also limits concurrency.
Raising the limits on in-flight batches alone does not create more workers.

Only failed items with `NO_AVAILABLE_HANDLE`, `TRANSFER_FAIL`, or
`RPC_FAIL` are eligible for retry. Successful items in the same batch
are never replayed. Each attempt revalidates the registration and the
source block. Stale blocks, invalid parameters, and file errors are
ineligible for retry. The request deadline and shutdown both stop further
retries. Shutdown interrupts any backoff wait immediately.

#### Movement History and Access Frequency

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `movement_tracker.shard_count` | `16` | Shards | Shards in the movement history table. Must be positive. |
| `movement_tracker.cooldown_ms` | `2000` | Milliseconds | Cooldown after a successful move, tracked separately for each direction. `0` disables this check. |
| `movement_tracker.minimum_residency_ms` | `1000` | Milliseconds | Minimum time a block must reside on the source tier before moving. `0` disables this check. |
| `movement_tracker.max_tracked_keys` | `65536` | Records | Budget for retained movement records. Must be positive. |
| `frequency_tracker.shard_count` | `16` | Shards | Shards in the access frequency table. Must be positive. |
| `frequency_tracker.max_snapshot_keys` | `4096` | Keys | Maximum keys in a hot-key snapshot. Must be positive. |
| `frequency_tracker.default_hot_key_num` | `64` | Keys | Default snapshot size when the caller omits the count. |
| `frequency_tracker.half_life_ms` | `30000` | Milliseconds | Half-life of access heat. Must be positive. |
| `frequency_tracker.entry_ttl_ms` | `300000` | Milliseconds | Idle time after which a sufficiently cold record can expire. Must be positive. |
| `frequency_tracker.expiry_threshold` | `0.05` | Positive number | Heat threshold used together with the idle time to determine whether a record can expire. |
| `frequency_tracker.max_tracked_keys` | `1048576` | Records | Budget for frequency records. Must be positive. This setting does not limit the number of stored keys. |

Movement records, frequency records, and allocator nodes on physical targets
have separate budgets. Increasing one leaves the other two unchanged.

(store-p2p-master-ha-configuration)=
## 4. Master High Availability Configuration

Two independent settings control Master high availability.
`enable_ha` enables primary election. `enable_oplog` enables the operation
log (OpLog) for cluster metadata. Enabling election leaves OpLog off by
default. To let standby Masters replay metadata changes from the primary,
enable both settings and give all Masters access to the same log.
Real Clients continue to store the object data.

### 4.1 Election and Primary Discovery

| Master parameter | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `enable_ha` | `false` | Boolean | Run a standalone Master when disabled. When enabled, use the selected backend to elect a primary. |
| `election_backend` | `etcd` | String | Choose `etcd` or `redis`. The build must include `STORE_USE_ETCD` or `STORE_USE_REDIS`, respectively. |
| `etcd_endpoints` | Empty | Endpoint list | Required for etcd election. Separate multiple endpoints with semicolons. The Master examples use `http://localhost:2379`. |
| `redis_endpoint` | Empty | `host:port` | Address for Redis election or Redis OpLog. The Master appends port `6379` to a hostname or bracketed IPv6 address if you omit the port. |

With Redis election, the primary supplies its view to the HA diagnostics
service. The etcd election path does not yet supply equivalent diagnostic
information. HA Doctor can incorrectly report a primary view mismatch or
an expired lease. Use Redis election if you rely on these checks.

**How a Real Client finds the primary**

When starting `mooncake_p2p_client`, set `--master_server_address`
(Section 3.1) according to the connection method. The hostnames below
are examples.

| Connection method | Example Real Client setting | Matching Master settings |
| --- | --- | --- |
| Direct | `master-a:50051` | Connect to the specified Master's RPC endpoint. |
| etcd discovery | `etcd://etcd-a:2379` | Use the same etcd cluster and cluster ID as the Master. |
| Redis discovery | `redis://redis-a:6379` | Use the same Redis service, database, and cluster ID as the Master. |

For both etcd and Redis discovery, match the Real Client's
`--redis_cluster_id` to the Master's `--cluster_id`. The Real Client must
be able to reach the RPC address advertised by every potential primary.
Use matching heartbeat port settings across all of them.

When a Real Client using Redis discovery rejoins the cluster, it
registers the node and its segments again but skips per-key publication
of existing replica locations. The routes available after failover depend
on the metadata the new primary has received. Check the OpLog and
standby synchronization settings when configuring Redis discovery.

### 4.2 Redis Connection and Primary Lease

The Master and Real Clients using `redis://` share the following settings.
Use the full option names on the command line. Remove the `--` prefix in
the Master configuration file and in Python configuration dictionaries.
In Python, use a dictionary to customize the cluster ID or Redis credentials.
The explicit-argument form of `setup_p2p_real_client` uses the built-in
discovery settings.

| Shared CLI option | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `--redis_username` | Empty | String | Redis ACL username. |
| `--redis_password` | Empty | String | Password for Redis authentication. |
| `--redis_db_index` | `0` | Nonnegative integer | Redis database number. |
| `--redis_master_view_ttl_sec` | `4` | Seconds | Lease duration for the primary view. Must be positive. Real Clients using Redis discovery also use this value to determine the threshold for consecutive heartbeat failures. |
| `--redis_heartbeat_interval_sec` | `1` | Seconds | Interval at which the primary renews its Redis lease. Must be positive and less than `--redis_master_view_ttl_sec`. |

Lease renewal takes place between the primary and Redis. Changing this
interval leaves both client heartbeat intervals unchanged, from Real
Client to Master and from Dummy Client to Real Client.

### 4.3 Operation Log and Standby Masters

| Master parameter | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `enable_oplog` | `false` | Boolean | Record changes to nodes, segments, and replica locations. With HA enabled, standby Masters can read and replay these entries. |
| `oplog_store_type` | `localfs` | String | Supported backends are `localfs` and `redis`. You can use etcd for election, but it cannot store the OpLog. |
| `oplog_data_dir` | `/tmp/mooncake_oplog` | Directory | Root directory for `localfs` logs. Masters on different hosts need access to the same log files. Identical local directory names alone do not provide shared storage. |
| `election_max_standby_lag_entries` | `0` | Entries | Maximum lag allowed before a standby can participate in an election. `0` requires the standby to catch up fully. It must also be watching the log and know the latest sequence ID. |
| `standby_oplog_pending_max_entries` | `1000` | Entries | Maximum entries a standby can buffer while waiting for earlier entries. Must be positive when OpLog is enabled. |
| `standby_oplog_poll_batch_size` | `1000` | Sequence IDs | Maximum sequence IDs scanned in one standby poll batch. Must be positive when OpLog is enabled. |
| `oplog_latest_stall_timeout_sec` | `10` | Seconds | How long the latest confirmed sequence ID can remain unchanged while entries are pending before HA Doctor reports a stall. `0` disables this check. |
| `oplog_catchup_stall_timeout_sec` | `10` | Seconds | How long the applied sequence ID of a watching standby can remain unchanged while it is behind before HA Doctor reports a catch-up stall. `0` disables this check. |

**Asynchronous writes to Redis OpLog**

Setting `oplog_store_type=redis` requires a build with Redis support and
a reachable `redis_endpoint`. The following options control the queue
for writes to Redis. The Real Client uses a separate queue for replica
location updates, described in Section 3.1.

| Master parameter | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `oplog_async_queue_max_entries` | `100000` | Entries | Capacity of the asynchronous write queue. Must be positive. |
| `oplog_async_write_batch_size` | `64` | Entries | Maximum entries in a Redis pipeline batch. Valid range is 1–1024. |
| `oplog_async_queue_overflow_mode` | `reject` | String | If the queue is full, the log write returns an error in `reject` mode and success in `bypass` mode. Both modes skip the entry. |
| `oplog_best_effort_max_retries` | `3` | Count | Maximum failed attempts to write a best-effort replica publication entry. Must be positive. The writer skips the entry once the limit is reached. This limit does not apply to required entries already in the queue. |

### 4.4 Snapshots and Automatic Redis OpLog Trimming

With both Master HA and OpLog enabled, a standby can restore metadata
from a snapshot and continue replay at the corresponding log position.

| Master parameter | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `standby_snapshot_service_port` | `0` | Port | Snapshot RPC listener port. `0` disables the service. Choose a port distinct from the main RPC and dedicated heartbeat ports so they can coexist after promotion. |
| `standby_snapshot_service_endpoint` | Empty | `host:port` | Override the snapshot address advertised through Redis. By default, the Master combines the RPC host and snapshot port. This setting leaves the listening port unchanged. |
| `standby_snapshot_sources` | Empty | Comma-separated endpoints | Explicit snapshot sources. When omitted, a standby using Redis OpLog can discover sources from the registry. |
| `standby_snapshot_chunk_size` | `256` | Records | Maximum records per snapshot chunk. Valid range is 1–4096. |
| `enable_oplog_auto_trim` | `false` | Boolean | Enable periodic trimming on the primary. Requires HA with Redis election and OpLog with Redis storage. |
| `oplog_auto_trim_interval_sec` | `10` | Seconds | Interval between trim cycles. |
| `oplog_trim_retention_entries` | `100000` | Entries | Minimum number of recent entries to retain. |
| `oplog_trim_delete_batch_size` | `10000` | Entries | Maximum entries to delete in one cycle. |
| `oplog_trim_min_snapshot_ready_standby_count` | `1` | Nodes | Minimum number of standbys required to advance the trim point. Each must be ready to serve a snapshot and have an advertised snapshot endpoint. |

When automatic trimming is enabled, the last four numeric settings must
all be positive. The trim point stays unchanged if too few standbys can
serve snapshots. Once enough are ready, their applied sequence IDs and
the retention count limit how far the trim point can advance.

## 5. Runtime Configuration

Each Real Client maintains its own runtime configuration. You can update
the `read` and `write` defaults while the service is running. Dummy Clients
sharing a Real Client use that service's defaults. An update affects only
that Real Client and leaves the startup file unchanged. On restart, the
service reloads its startup configuration.

### 5.1 Sources and Scope

1. A standalone Real Client takes its initial settings from `--runtime_config`. In Python, use the dictionary key or named argument `runtime_config`.
2. Only when the explicit value is empty does the Real Client read `MC_RUNTIME_CONFIG`. Both sources accept a JSON file path or an inline JSON object. When both are empty, the built-in defaults apply.
3. Only the fields present in the selected JSON object override the defaults. The client never merges the explicit input with the environment variable. An unreadable file, invalid JSON, or a root value other than an object causes initialization to fail.
4. Use HTTP to update the running Real Client's defaults. Each read or write uses the defaults in effect when it selects its configuration, unless the request supplies a complete configuration object.

The storage tiers in Section 3.2, the transfer direction selected at
startup, and the Master HA settings in Section 4 cannot be changed through
these endpoints.

**Optional KVCS cold tier.** The top-level Boolean `kvcs_enabled` defaults
to `false`. A non-Boolean value fails initialization. Change this setting
in the startup configuration and restart the Real Client. If the KVCS
backend fails to start, ordinary Store-P2P operations remain available.
Check the effective state with `GET /kvcs/config`. See the
[DataManager guide](../../design/store/store-p2p/client/data-manager.md)
for build requirements, environment variables, and cold read behavior.

### 5.2 Read Settings

The Real Client checks its local index first. On a local miss, if remote
reads are available, the client tries cached routes before querying the
Master. The following filters apply **when the Master looks up a read
route**. Local hits and cached routes bypass this filtering step.

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `read.max_candidates` | `0` | Nodes | `0` returns all eligible nodes. If more nodes qualify than a positive limit permits, the Master prefers nodes with higher-priority segments. |
| `read.p2p_config.tag_filters` | `[]` | Array of strings | Exclude segments carrying any of the listed tags. An empty list excludes no tags. |
| `read.p2p_config.priority_limit` | `0` | Integer | Exclude segments with a priority below this value. |

When several segments on the same node qualify, the Master keeps only
the highest-priority segment on that node. Put the two read filters under
`read.p2p_config`. The corresponding write filters go directly under `write`.

### 5.3 Write Settings

| JSON path | Default | Type or unit | Description and constraints |
| --- | --- | --- | --- |
| `write.max_candidates` | `2` | Nodes | Maximum candidate nodes the Master returns per key. `0` returns all eligible candidates. The candidate count does not determine the replica count. |
| `write.strategy` | `1` | Integer enum | `0` (`ORDERED`) scans nodes in collection order. `1` (`RANDOM`) shuffles the nodes before scanning. `2` (`CAPACITY_PRIORITY`) examines nodes with more available capacity first. |
| `write.remote_weight` | `0.5` | Ratio | When online, `0` forces a local write and `1` forces a remote write. Intermediate values affect candidate scores. `0.5` gives local and remote nodes equal weight. |
| `write.local_write_waterline` | `0.5` | Ratio | Write locally without consulting the Master when eligible local utilization is strictly below this threshold. `0` disables the threshold check. |
| `write.top_tier_only` | `true` | Boolean | With `true`, count only the highest-priority eligible tiers, including ties. With `false`, count all eligible tiers. This affects both the local threshold check and the Master's capacity scores. |
| `write.early_return` | `true` | Boolean | Stop searching for a key once enough candidates qualify. With `max_candidates=0`, the Master visits every node. |
| `write.tag_filters` | `[]` | Array of strings | Exclude segments with any listed tag from capacity calculations. |
| `write.priority_limit` | `0` | Integer | Exclude segments below this priority from capacity calculations. |

**Local writes and Master placement.** In local-only or degraded mode,
the Real Client attempts only local writes. When online, it first checks
whether `remote_weight` forces a local or remote write. For intermediate
weights, local utilization is `1 - total free bytes / total capacity`
across eligible tiers. If there is no eligible capacity or utilization
is at or above the threshold, the Real Client asks the Master for
candidates. The requesting node can still be among them.

**Candidate ranking.** The Master visits nodes in the order determined by
the strategy. It excludes existing owners of the key, unavailable nodes,
and nodes with insufficient free capacity. A remote node scores
`free ratio × remote_weight`. The requester scores
`free ratio × (1 - remote_weight)`. `RANDOM` preserves the shuffled order.
The other strategies sort the collected candidates by descending score,
breaking ties in favor of more free capacity. To compare scores across
all eligible nodes, disable `early_return` and use a nonrandom strategy.

**Validation.** When loading or updating JSON, the Real Client clamps
`remote_weight` and `local_write_waterline` to `[0, 1]`. It rejects the
combination if both are `0` or both are `1`. An invalid combination at
startup prevents initialization. A rejected runtime update leaves the
previous write settings intact. Per-request configurations are also
checked for these two combinations.

### 5.4 Updating a Running Client

Use the Real Client's HTTP port to read and update its configuration.
`GET /config` returns the current read and write defaults. Use
`GET /config/read` or `GET /config/write` to retrieve one section.

| HTTP endpoint | Example request body | Effect |
| --- | --- | --- |
| `POST /config/update` | `{"read":{"max_candidates":1},"write":{"max_candidates":3}}` | Update either or both sections. Omitted fields retain their current values. |
| `POST /config/update_read` | `{"p2p_config":{"tag_filters":["slow"]}}` | Send just the fields inside `read`. This example excludes segments tagged `slow`. |
| `POST /config/update_write` | `{"remote_weight":0.6}` | Send just the fields inside `write`. |
| `POST /config/set?section=write&key=max_candidates` | `4` | Set one existing top-level field of a section. To change nested read filters, use the `p2p_config` object. |

A new tag array replaces the previous array. Send `[]` to clear it.
Section updates can ignore unknown fields or values of the wrong type.
Tag arrays retain only strings. **When one request updates both sections,
a rejected write update can still leave the read changes in effect.**
Read back the effective settings with `GET /config` after an update,
especially when changing both sections in one request.

### 5.5 Per-Request Overrides

For operations that accept `config`, pass a `P2PReadRouteConfig` for
reads or a `P2PWriteRouteConfig` for writes. Omit it to use the Real
Client's current defaults. An explicit object supplies the entire
configuration for that call. Fields you leave unset on a new object retain
the type's built-in defaults. A read request object exposes `tag_filters`
and `priority_limit` directly. Only the runtime JSON nests these fields
under `read.p2p_config`. All keys in one batch use the same configuration.

**Example 3. Trace the effective settings for a write**

Suppose `MC_RUNTIME_CONFIG` contains `{"write":{"max_candidates":8}}`
and you explicitly supply the following `runtime_config`.

```json
{
    "write": {"max_candidates": 4, "remote_weight": 0.6},
    "read": {"p2p_config": {"tag_filters": ["slow"]}}
}
```

Next, send `{"max_candidates":3}` to `POST /config/update_write`.
For one write, pass a new `P2PWriteRouteConfig` and set only
`max_candidates` to `1`.

| Stage | `max_candidates` | `remote_weight` | Explanation |
| --- | --- | --- | --- |
| After initialization | `4` | `0.6` | The explicit input takes precedence. The client ignores the environment value of `8`. |
| After the HTTP update | `3` | `0.6` | The update changes only the candidate count and preserves the previous weight. |
| Write with an explicit object | `1` | `0.5` | The request supplies the entire policy. The weight takes the object's built-in value. |
| Next write without an override | `3` | `0.6` | The per-request override left the service defaults unchanged. |
