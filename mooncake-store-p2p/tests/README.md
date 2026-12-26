# Store-P2P Tests and Validation

For C++ changes, look up the test file and CTest name by component in
Section 2. For changes to the Python API or package, use the integration
scripts in Section 3. Section 4 lists the standalone stress tests and
benchmarks.

## 1. Running the Native Tests

Run the commands below from the repository root on Linux after building the
tests. Configure CMake with `WITH_STORE_P2P=ON` and `BUILD_UNIT_TESTS=ON`. The
[Store-P2P CI job](../../.github/workflows/_ci-heavy.yml) builds the component
and its tests with the Ninja target `mooncake-store-p2p/all`. Building
`build_store_p2p` alone leaves out the test binaries.

**List the registered tests.** Adjust `build_dir` to match your build
directory. The `-N` option lists the tests registered in that build without
running them.

```bash
build_dir="$PWD/build"
test_dir="$build_dir/mooncake-store-p2p/tests"
ctest --test-dir "$test_dir" -N
```

**Select tests for a change.** For example, after changing the limit on
replica owners per key, run the route table tests first. Then check write
placement and RPC behavior on the Master. The `-R` option matches CTest names.
With `--no-tests=error`, CTest reports an error if the pattern matches
nothing.

```bash
ctest --test-dir "$test_dir" -R '^p2p_route_table_test$' --no-tests=error --output-on-failure
ctest --test-dir "$test_dir" -R '^p2p_master_(service|rpc)_test$' --no-tests=error --output-on-failure
```

**Run one GoogleTest case.** Pass the case name directly to the binary. This
case checks that the Master counts a node as one owner when two segments on
that node hold replicas of the same key.

```bash
"$test_dir/p2p_route_table_test" --gtest_filter=P2PRouteTableTest.CountsUniqueClientsForRouteLimit
```

**Run the full native suite.** Running the entire test directory includes
common tests that lack the `p2p` label. If you enabled `STORE_USE_REDIS`,
prepare a dedicated Redis test instance as described in Section 2.6. The
Store-P2P CI job also starts an HTTP metadata server at `127.0.0.1:8080`.

```bash
ctest --test-dir "$test_dir" --parallel 1 --no-tests=error --output-on-failure
```

To check whether a specific case ran, add `-V` to the CTest command and
inspect the GoogleTest output. A CTest entry can pass even when GoogleTest
marks individual cases as `SKIPPED`.

## 2. C++ Test Inventory

See [CMakeLists.txt](CMakeLists.txt) and
[e2e/CMakeLists.txt](e2e/CMakeLists.txt) for the binaries, arguments, and
environment settings for each CTest entry. C++ test file paths are relative to
`mooncake-store-p2p/tests/`.

### 2.1 Common Utilities

For memory allocation, see the [buffer allocator](../src/allocator.cpp),
[OffsetAllocator](../src/offset_allocator.cpp), and
[client buffers](../src/client_buffer.cpp). Networking, serialization, and
synchronization utilities live in the [common headers](../include/common/) and
[source files](../src/common/).

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`buffer_allocator_test.cpp`](buffer_allocator_test.cpp) | `buffer_allocator_test_p2p` | Buffer allocation and release, concurrent allocation, exhaustion, and usage tracking |
| [`offset_allocator_test.cpp`](offset_allocator_test.cpp) | `offset_allocator_test_p2p` | Coalescing free ranges, estimating the largest free range, and saving and restoring allocator state |
| [`client_buffer_test.cpp`](client_buffer_test.cpp) | `client_buffer_test_p2p` | Ownership of external buffers, handle moves, and slice boundaries |
| [`hugepage_config_test.cpp`](hugepage_config_test.cpp)<br>[`hugepage_size_env_test.cpp`](hugepage_size_env_test.cpp) | `hugepage_config_test_p2p` | Huge page settings, page size parsing, and `mmap` and `memfd` flags |
| [`mmap_arena_fallback_test.cpp`](mmap_arena_fallback_test.cpp) | `mmap_arena_fallback_test_p2p` | Page alignment, size overflow, and failure handling for explicit huge page requests |
| [`byte_size_test.cpp`](byte_size_test.cpp) | `byte_size_test_p2p` | Conversion between byte counts and strings with units |
| [`network_test.cpp`](network_test.cpp) | `network_test_p2p` | Port conflicts, automatic port binding and release, and loopback address lookup |
| [`ipv6_parsing_test.cpp`](ipv6_parsing_test.cpp) | `ipv6_parsing_test_p2p` | IPv6 address recognition, bracket handling, and host and port parsing |
| [`serializer_test.cpp`](serializer_test.cpp) | `serializer_test_p2p` | Serialization of objects and pointers, and handling of corrupt input |
| [`mutex_test.cpp`](mutex_test.cpp) | `mutex_test_p2p` | Shared and exclusive lock behavior, concurrent readers, and nonblocking lock attempts |
| [`inflight_tracker_test.cpp`](inflight_tracker_test.cpp) | `inflight_tracker_test_p2p` | Rejecting new operations after close and waiting for in-flight operations to finish |
| [`hybrid_metric_test.cpp`](hybrid_metric_test.cpp) | `hybrid_metric_test_p2p` | Label deduplication and zero values in serialized histograms |
| [`utils_test.cpp`](utils_test.cpp) | `utils_test_p2p` | All-zero UUID detection, label precedence during merges, and string splitting |

One case in `mmap_arena_fallback_test_p2p` verifies that a failed request for
huge pages never silently falls back to regular pages. It runs only on hosts
without reserved huge pages. With huge pages enabled, `client_buffer_test_p2p`
skips the case that requires a regular page mapping.

### 2.2 Master and Routing

For [route table](../src/master/p2p_route_table.cpp) changes, check what
happens when clients publish or withdraw replica locations. If you change how
the [Master service](../src/master/p2p_master_service.cpp) selects candidates,
also check [client state](../src/master/p2p_client_meta.cpp) and
[segment capacity](../src/master/p2p_segment_manager.cpp).

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`p2p_route_table_test.cpp`](p2p_route_table_test.cpp) | `p2p_route_table_test` | Publishing and withdrawing locations, counting owners by node, and cleaning up routes by node and segment |
| [`p2p_master_service_test.cpp`](p2p_master_service_test.cpp) | `p2p_master_service_test` | Registration, service readiness, read policy filters, and write placement |
| [`p2p_client_manager_test.cpp`](p2p_client_manager_test.cpp) | `p2p_client_manager_test` | Concurrent registration, deregistration, heartbeat updates, and cleanup after timeouts |
| [`p2p_client_meta_test.cpp`](p2p_client_meta_test.cpp) | `p2p_client_meta_test` | Recovery from disconnects, segment snapshots, available capacity, and candidate scoring |
| [`p2p_segment_manager_test.cpp`](p2p_segment_manager_test.cpp) | `p2p_segment_manager_test` | Segment mounts and unmounts, aggregate capacity, and usage tracking |
| [`p2p_rpc_types_test.cpp`](p2p_rpc_types_test.cpp) | `p2p_rpc_types_test` | RPC method IDs, service state in heartbeats, and key views in batch route requests |
| [`p2p_master_rpc_test.cpp`](p2p_master_rpc_test.cpp) | `p2p_master_rpc_test` | Batch response order, per-item errors, and draining in-flight RPCs during shutdown |
| [`p2p_master_http_endpoints_test.cpp`](p2p_master_http_endpoints_test.cpp) | `p2p_master_http_endpoints_test` | Health checks, batch route queries, voluntary stepdown, and HA Doctor diagnostics |
| [`p2p_master_metrics_test.cpp`](p2p_master_metrics_test.cpp) | `p2p_master_metrics_test` | Component information, counter resets, and metric serialization |
| [`client_metrics_aggregator_test.cpp`](client_metrics_aggregator_test.cpp) | `client_metrics_aggregator_test` | Aggregating client deltas, removing a client's contribution, and tracking key retention times |

### 2.3 Real and Dummy Clients

For buffer I/O in the [Real Client](../src/client/p2p_real_client.cpp), start
with `p2p_real_client_test`. For memory registration or connection shutdown
between a [Dummy Client](../src/client/p2p_dummy_client.cpp) and a shared
Real Client, start with `real_client_deployment_test_p2p`.

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`client_config_builder_test.cpp`](client_config_builder_test.cpp) | `p2p_client_config_builder_test` | Configuration sources and precedence, protocol validation, and transfer direction checks |
| [`client_auto_port_config_test.cpp`](client_auto_port_config_test.cpp) | `client_auto_port_config_test_p2p` | Automatic port ranges, retry counts, and defaults for invalid settings |
| [`p2p_kvcs_tuning_test.cpp`](p2p_kvcs_tuning_test.cpp) | `p2p_kvcs_tuning_test` | KVCS settings, batch limits, concurrent queries, read lengths, and timeout handling (`WITH_STORE_P2P_KVCS=ON` only) |
| [`runtime_config_store_test.cpp`](runtime_config_store_test.cpp) | `runtime_config_store_test` | Reading and patching runtime I/O settings and handling invalid updates |
| [`p2p_real_client_test.cpp`](p2p_real_client_test.cpp) | `p2p_real_client_test` | Initialization, repeated close calls, batch I/O, and undersized destination buffers |
| [`p2p_real_client_test.cpp`](p2p_real_client_test.cpp) | `p2p_real_client_ipv6_test` | Writing and reading back an object over IPv6 loopback |
| [`p2p_client_integration_in_process_test.cpp`](p2p_client_integration_in_process_test.cpp) | `p2p_client_integration_test` | Local I/O, batch queries, and deletion with the Master and client in one process |
| [`real_client_deployment_test.cpp`](real_client_deployment_test.cpp) | `real_client_deployment_test_p2p` | Passing file descriptors over Unix domain sockets, shared memory bounds, and cleanup on disconnect or close |
| [`shm_helper_test.cpp`](shm_helper_test.cpp) | `shm_helper_test_p2p` | Shared memory allocation, lookup, release, and parallel page prefaulting |
| [`p2p_register_concurrency_test.cpp`](p2p_register_concurrency_test.cpp) | `p2p_register_concurrency_test` | Concurrent registration, deregistration, and shutdown, repeated registration, and rejoining from local-only mode |
| [`heartbeat_dedicated_port_test.cpp`](heartbeat_dedicated_port_test.cpp) | `heartbeat_dedicated_port_test` | Separate ports for heartbeats and application RPCs, port mismatches, and reconnection after a Master restart |
| [`route_cache_test.cpp`](route_cache_test.cpp) | `route_cache_test` | Route expiration and renewal, replica removal, and reclamation during concurrent access |
| [`async_metadata_notifier_test.cpp`](async_metadata_notifier_test.cpp) | `async_metadata_notifier_test` | Coalescing and batching location updates, processing the recovery queue, and handling shutdown |
| [`p2p_client_http_endpoints_test.cpp`](p2p_client_http_endpoints_test.cpp) | `p2p_client_http_endpoints_test` | HTTP reads, writes, and deletes, request body limits, registration, and deregistration |
| [`p2p_client_metrics_test.cpp`](p2p_client_metrics_test.cpp) | `p2p_client_metrics_test` | Client metric snapshots and reporting, heartbeat failures, and key retention times |
| [`client_http_metrics_test.cpp`](client_http_metrics_test.cpp) | `client_http_metrics_test` | Client and peer metrics over HTTP, separate endpoints, and behavior when metrics are disabled |
| [`p2p_client_rdma_notify_test.cpp`](p2p_client_rdma_notify_test.cpp) | `p2p_client_rdma_notify_test` | RDMA notifications disabled on the client's own Transfer Engine (TE) and preserved on a caller-supplied TE |

With `WITH_STORE_P2P_KVCS=ON`, the build requires `kvcs=1.0.2` through
`pkg-config`. CTest runs `p2p_kvcs_tuning_test` with the
[fake KVCS SDK](fake_p2p_kvcs_sdk.cpp) on its library search path.

`p2p_real_client_test` and `p2p_real_client_ipv6_test` run the same binary.
The first entry excludes `IPv6LoopbackPutGet`. For the second, CTest sets
`MC_USE_IPV6=1` and selects only that case. GoogleTest skips the case if IPv6
loopback is unavailable.

`p2p_client_rdma_notify_test` requires Classic TE. GoogleTest skips its cases
when the engine uses TENT or no usable RDMA device is available.

### 2.4 Peer RPC and Data Transfer

For RPC changes, check the tests for both the
[requester](../src/client/peer_client.cpp) and the
[receiver](../src/client/client_rpc_service.cpp). If you change forward or
reverse transfers in [P2PClientService](../src/client/p2p_client_service.cpp),
also check remote reads and writes.

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`peer_client_test.cpp`](peer_client_test.cpp) | `peer_client_test` | Synchronous and asynchronous RPCs, pinning and unpinning blocks for reads, and reserving, committing, and revoking writes |
| [`client_rpc_service_test.cpp`](client_rpc_service_test.cpp) | `client_rpc_service_test` | Validating remote buffers and tokens and allowing in-flight requests to return tokens during shutdown |
| [`p2p_client_integration_cross_process_test.cpp`](p2p_client_integration_cross_process_test.cpp) | `p2p_client_cross_process_test` | Remote batch I/O, forward and reverse transfers, deletion across nodes, and partial failures |

`peer_client_test` carries the `unit` label and starts an RPC server in a
child process. In `p2p_client_cross_process_test`, the Master runs in a child
process and both clients run in the parent. To exercise I/O between
Real Clients in separate processes, use `test_p2p_cross_process_io.py` in
Section 3.

### 2.5 DataManager

[DataManager](../src/client/data_manager.cpp) handles local block I/O and
manages block lifetimes. For changes to its observable behavior, start with
`data_manager_contract_test`, then select tests for the affected
[internal components](../src/client/data_manager/).

**I/O and configuration**

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`data_manager_contract_test.cpp`](data_manager_contract_test.cpp) | `data_manager_contract_test` | I/O across one or more buffers, write reservations and commits, and reclamation and errors when space runs low |
| [`data_manager/config_test.cpp`](data_manager/config_test.cpp) | `data_manager_config_test` | Tier defaults, inheritance and overrides, invalid parameters, and initialization failures |
| [`data_manager/replay_test.cpp`](data_manager/replay_test.cpp) | `data_manager_replay_test` | Comparing results and callbacks after replaying the same operations on two fresh DataManager instances |
| [`data_manager/review_regression_test.cpp`](data_manager/review_regression_test.cpp) | `review_regression_test` | Deletion across tiers, asynchronous copies, lease expiry, and draining in-flight work during shutdown |
| [`data_manager/metrics_test.cpp`](data_manager/metrics_test.cpp) | `metrics_test` | Per-tier usage, shutdown timeouts, event processing, and hot key snapshot metrics |

**Blocks and leases**

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`data_manager/block_registry_test.cpp`](data_manager/block_registry_test.cpp) | `block_registry_test` | Concurrent registration of the same key and allocation of a fresh identity after retirement |
| [`data_manager/block_index_test.cpp`](data_manager/block_index_test.cpp) | `block_index_test` | Insertion, lookup, deletion by block ID, shard snapshots, and concurrent access |
| [`data_manager/block_index_ordering_test.cpp`](data_manager/block_index_ordering_test.cpp) | `block_index_ordering_test` | Eviction candidate ordering, reordering after access, and concurrent block replacement |
| [`data_manager/block_index_failure_test.cpp`](data_manager/block_index_failure_test.cpp) | `block_index_failure_test` | Rolling back index and ordering changes after allocation failure and releasing rejected blocks |
| [`data_manager/block_pool_test.cpp`](data_manager/block_pool_test.cpp) | `block_pool_test` | DRAM and SSD allocation and reclamation, alignment, I/O bounds, and capacity accounting |
| [`data_manager/tiler_manager_test.cpp`](data_manager/tiler_manager_test.cpp) | `tiler_manager_test` | Tier selection by priority, shared registration across tiers, and deletion of individual replicas |
| [`data_manager/lease_manager_test.cpp`](data_manager/lease_manager_test.cpp) | `lease_manager_test` | Concurrent write reservations, read pins, token validation, and lease expiry |

**Copies and transfers**

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`data_manager/p2p_local_copy_engine_test.cpp`](data_manager/p2p_local_copy_engine_test.cpp) | `local_copy_engine_test` | Local copy selection, byte-for-byte copies between DRAM and SSD, failure, and cancellation |
| [`data_manager/transfer_coordinator_test.cpp`](data_manager/transfer_coordinator_test.cpp) | `transfer_coordinator_test` | Buffer lifetime between a reported timeout and actual transfer completion |
| [`data_manager/data_manager_transfer_test.cpp`](data_manager/data_manager_transfer_test.cpp) | `data_manager_transfer_test` | Protection of the destination block if a lease expires, a transfer fails, or shutdown begins during a reverse write |
| [`data_manager/data_manager_rdma_test.cpp`](data_manager/data_manager_rdma_test.cpp) | `data_manager_rdma_test` | RDMA loopback I/O, scatter reads, and gather writes. A partial write failure must leave the block uncommitted. |

`transfer_coordinator_test` and `data_manager_transfer_test` require
Classic TE. GoogleTest skips these cases if either `MC_USE_TENT` or
`MC_USE_TEV1` is set, regardless of its value. `local_copy_engine_test` skips
the case for rejected TCP writes when using TENT or when `MC_TCP_PROTO=1`.
`data_manager_rdma_test` skips its cases if no accessible RDMA device has an
active port.

**Tier migration and eviction**

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`data_manager/event_center_test.cpp`](data_manager/event_center_test.cpp) | `event_center_test` | Event queuing, coalescing, delivery, and draining pending events at shutdown |
| [`data_manager/frequency_tracker_test.cpp`](data_manager/frequency_tracker_test.cpp) | `frequency_tracker_test` | Decay of access frequency, hot key snapshots, and the initial score of a recreated key |
| [`data_manager/tinylfu_sketch_test.cpp`](data_manager/tinylfu_sketch_test.cpp) | `tinylfu_sketch_test` | Frequency estimates, counter saturation, and periodic decay |
| [`data_manager/tier_graph_test.cpp`](data_manager/tier_graph_test.cpp) | `tier_graph_test` | Target selection for offload and promotion, including unreachable tiers and existing replicas |
| [`data_manager/movement_consumers_test.cpp`](data_manager/movement_consumers_test.cpp) | `movement_consumers_test` | Offloading cold blocks at the high watermark and promoting frequently read blocks |
| [`data_manager/movement_tracker_test.cpp`](data_manager/movement_tracker_test.cpp) | `movement_tracker_test` | Deduplication of in-flight moves, cooldown periods, and minimum residency |
| [`data_manager/migration_engine_test.cpp`](data_manager/migration_engine_test.cpp) | `migration_engine_test` | Source replica retention or removal, location updates, and per-item retries during replication and migration |
| [`data_manager/eviction_policy_test.cpp`](data_manager/eviction_policy_test.cpp) | `eviction_policy_test` | Reclamation targets based on watermarks and write rates, excluding space that cannot be reclaimed |
| [`data_manager/evict_engine_test.cpp`](data_manager/evict_engine_test.cpp) | `evict_engine_test` | Evicting cold blocks in order, skipping replaced blocks, and reporting replica removal |

### 2.6 High Availability and Metadata Recovery

For changes to client reconnection or recovery after a Master restart, start
with the [metadata recovery worker](../src/ha/metadata_recovery_worker.cpp).
For replication between primary and standby Masters, check how the primary
records operations in the [operation log (OpLog)](../src/ha/oplog/), how the
standby replays them, and how it takes over.

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`p2p_client_ha_test.cpp`](p2p_client_ha_test.cpp) | `p2p_client_ha_test` | Master discovery settings, heartbeat failure thresholds, and retries after discovery failures |
| [`ha_integration_test.cpp`](ha_integration_test.cpp) | `ha_integration_test` | Degraded mode, re-registration, recovery after a Master restart, and reporting missing segments |
| [`metadata_recovery_worker_test.cpp`](metadata_recovery_worker_test.cpp) | `metadata_recovery_worker_test` | Scanning and republishing local replicas, registration without a scan, retries, and cancellation |
| [`ha/p2p_election_readiness_test.cpp`](ha/p2p_election_readiness_test.cpp) | `p2p_election_readiness_test` | Election eligibility when the latest log sequence is unknown, the standby lags, or a Master restarts quickly |
| [`ha/oplog/standby_state_machine_test.cpp`](ha/oplog/standby_state_machine_test.cpp) | `standby_state_machine_test_p2p` | Standby connection, synchronization, reconnection, and readiness for promotion |
| [`ha/ha_status_test.cpp`](ha/ha_status_test.cpp) | `ha_status_test` | Primary and standby state, mismatched views of the primary, and updates to HA Doctor diagnostics |
| [`ha/oplog/ha_metric_manager_test.cpp`](ha/oplog/ha_metric_manager_test.cpp) | `ha_metric_manager_test_p2p` | Log sequence numbers, replication lag, write failures, and retry metrics |
| [`ha/oplog/oplog_manager_test.cpp`](ha/oplog/oplog_manager_test.cpp) | `oplog_manager_test` | Log sequence assignment, append, persistence, and checksum verification |
| [`ha/oplog/oplog_serializer_test.cpp`](ha/oplog/oplog_serializer_test.cpp) | `oplog_serializer_test` | Payload serialization and deserialization, missing fields, and size limits |
| [`ha/oplog/localfs_oplog_store_test.cpp`](ha/oplog/localfs_oplog_store_test.cpp) | `localfs_oplog_store_test` | Reading and writing local log segments, detecting corruption, and removing old segments |
| [`ha/oplog/oplog_applier_test.cpp`](ha/oplog/oplog_applier_test.cpp) | `oplog_applier_test_p2p` | Applying entries in order, buffering out-of-order entries, filling gaps, and handling checksum failures |
| [`ha/oplog/oplog_replicator_test.cpp`](ha/oplog/oplog_replicator_test.cpp) | `oplog_replicator_test` | Replication progress, missing ranges, and health after a failure to apply an entry |
| [`ha/oplog/p2p_oplog_test.cpp`](ha/oplog/p2p_oplog_test.cpp)<br>[`ha/oplog/p2p_oplog_applier_test.cpp`](ha/oplog/p2p_oplog_applier_test.cpp)<br>[`ha/oplog/p2p_record_oplog_test.cpp`](ha/oplog/p2p_record_oplog_test.cpp)<br>[`ha/oplog/p2p_standby_metadata_store_test.cpp`](ha/oplog/p2p_standby_metadata_store_test.cpp)<br>[`ha/oplog/p2p_hot_standby_service_test.cpp`](ha/oplog/p2p_hot_standby_service_test.cpp) | `p2p_oplog_test` | Recording Master operations, encoding and decoding entries, standby replay, snapshot recovery, and promotion |

**Tests registered with Redis support.** CTest adds the following entries only
when you configure the build with `STORE_USE_REDIS=ON`. Use a dedicated Redis
test instance. The election and failover tests connect to `127.0.0.1:6379` by
default, write and delete test keys, and fail if Redis is unavailable.

| Test file | CTest name | Coverage |
| --- | --- | --- |
| [`redis_election_helper_test.cpp`](redis_election_helper_test.cpp) | `redis_election_helper_test` | Contested elections, lease renewal and release, and recovery after connection loss |
| [`ha/oplog/redis_oplog_store_test.cpp`](ha/oplog/redis_oplog_store_test.cpp) | `redis_oplog_store_test` | Persistence, ordered reads, and batch write retries. GoogleTest skips cases that depend on Redis if the server is unavailable. |
| [`ha/oplog/redis_oplog_trim_worker_test.cpp`](ha/oplog/redis_oplog_trim_worker_test.cpp) | `redis_oplog_trim_worker_test` | Computing the log trim point from snapshot progress and retention settings without connecting to Redis |
| [`e2e/redis_chaos_test.cpp`](e2e/redis_chaos_test.cpp)<br>[`e2e/process_handler.cpp`](e2e/process_handler.cpp) | `redis_chaos_test` | Voluntary stepdown, failover, log catch-up, and client discovery of the new primary with three Master processes |

CTest runs `redis_chaos_test` serially and passes it the paths to the Master
binary and [`clientctl_p2p`](e2e/clientctl.cpp). CTest registers
`p2p_client_ha_test` in every native test build. With Redis enabled, the
binary includes an extra Master discovery case that connects to local Redis.

## 3. Python Integration Tests

Use the installed Python component to check changes to the
[Python API](../../python/mooncake/store/p2p/store.py) or
[native bindings](../python/p2p_store_py.cpp). Both scripts create a temporary
virtual environment and copy the package from
`$MOONCAKE_PYTHON_PREFIX/mooncake/`. Follow the
[CI installation steps](../../.github/workflows/_ci-heavy.yml) to make sure
this directory contains the extensions, executables, and configuration files
installed by CMake, along with the
[Python package sources](../../python/mooncake/).

### 3.1 Read/Write Smoke Test for the Installed Package

Set `MOONCAKE_PYTHON_PREFIX` to the installation prefix containing
`mooncake/`. The [smoke script](../../scripts/ci/run_store_p2p_smoke.sh)
checks the paths of imported modules and the backend selected by
`mooncake.store`, queries the versions of the Master and Real Client binaries,
and invokes the
[read/write script](../scripts/tests/client/test-client-rw-cli.sh). It uses
Classic TE over TCP by default.

```bash
export MOONCAKE_PYTHON_PREFIX=/path/to/python-component-prefix
bash scripts/ci/run_store_p2p_smoke.sh "$MOONCAKE_PYTHON_PREFIX"
```

The [service startup helpers](../scripts/lib/integration_utils.sh) need three
free local ports. The HTTP metadata server uses `8080`, the Master uses
`50051`, and the shared Real Client uses `50052`. The cross-process test must
run before any other Real Client joins the Master. The script runs the first
two tests below before starting the shared Real Client.

| Test file | Coverage |
| --- | --- |
| [`test_p2p_cross_process_io.py`](../../python/tests/store/p2p/test_p2p_cross_process_io.py) | Read and write policies and remote I/O in both transfer directions with one Real Client per process |
| [`test_p2p_distributed_object_store.py`](../../python/tests/store/p2p/test_p2p_distributed_object_store.py) | Client lifecycle, reuse of a caller-supplied TE, I/O with bytes and registered buffers, and batch result order |
| [`dummy_client_integration.py`](../../python/tests/store/p2p/dummy_client_integration.py) | Single and batch I/O through a Dummy Client using shared memory |
| [`test_p2p_multi_dummy_clients.py`](../../python/tests/store/p2p/test_p2p_multi_dummy_clients.py) | Two Dummy Clients sharing one Real Client, each reading and deleting the key written by the other |

### 3.2 Python Compatibility Tests

Use the same installation prefix as above. The
[nightly script](../../scripts/ci/run_store_p2p_nightly.sh) installs `msgpack`
and the CPU build of PyTorch in the temporary environment, then runs the
[compatibility script](../scripts/e2e/run-python-compat-e2e.sh) with
Classic TE over TCP. This suite uses local ports `8080` and `50051`.

```bash
bash scripts/ci/run_store_p2p_nightly.sh python-compat
```

| Test file | Coverage |
| --- | --- |
| [`test_put_get_tensor.py`](../../python/tests/store/p2p/test_put_get_tensor.py) | Tensor and metadata I/O, batch operations, and saving and loading files. The suite skips cases that require `safetensors` if the package is missing. |
| [`mooncake-wheel/tests/test_put_get_tensor.py`](../../mooncake-wheel/tests/test_put_get_tensor.py) | Only `TestCodecInference` runs from this file. It checks codec inference for tensors, byte strings, and nested data. |
| [`async_store_integration.py`](../../python/tests/store/p2p/async_store_integration.py) | Asynchronous single and batch I/O for byte strings and tensors |

The [nightly workflow](../../.github/workflows/nightly.yml) uses `all` mode to
run the TCP smoke test once with Classic TE and once with TENT, followed by
the compatibility suite with Classic TE. The scripts print the log directory
for each run. Local runs use separate subdirectories under
`/tmp/mooncake-tests/` by default. Set `MOONCAKE_TEST_LOG_DIR` to choose a
different log root.

## 4. Stress Tests and Benchmarks

Run these tools separately. The CTest results in Section 1 exclude them.

| Program or script | Purpose | Requirements |
| --- | --- | --- |
| [`stress_workload_test_p2p`](stress_workload_test.cpp) | Measure read and write throughput and latency across thread counts, object sizes, and batch sizes. | Requires a reachable Master. The default protocol is RDMA. Use `--protocol=tcp` for TCP. |
| [`stress_single_workload_runner.py`](stress_single_workload_runner.py) | Start a Master, repeat a single configuration or sweep multiple configurations, and export CSV or JSON results. | Check the binary paths in `MASTER_BIN` and `TEST_BIN`. Keep ports `50051` and `9003` free. |
| [`peer_client_perf_test`](peer_client_perf_test.cpp) | Compare synchronous and asynchronous RPC overhead on failures and measure RDMA I/O at different concurrency levels. | RDMA cases require a usable device and both `MC_METADATA_ADDR` and `MC_LOCAL_HOSTNAME`. They skip if either variable is missing. |
| [`allocator_bench_p2p`](../benchmarks/allocator_bench.cpp) | Measure space utilization and allocation time in OffsetAllocator. | Set `BUILD_BENCHMARK=ON` to include this [benchmark target](../benchmarks/CMakeLists.txt). |
