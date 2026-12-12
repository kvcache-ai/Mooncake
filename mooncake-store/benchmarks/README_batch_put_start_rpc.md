# BatchPutStart control-RPC benchmark

`batch_put_start_rpc_bench` measures the synchronous
`MasterClient::BatchPutStart` round trip. It includes request length aggregation,
RPC transport/serialization, Master processing and response decoding. Key
construction, connection setup, barriers and `BatchPutRevoke` are outside the
timed region. No object payload is transferred.

Build with `BUILD_BENCHMARK=ON`:

```bash
cmake --build build --target mooncake_master batch_put_start_rpc_bench
```

Start a dedicated Master. For the bounded offset allocation path, select
`--memory_allocator=offset --allocation_strategy=random`, disable multi-tenancy,
and keep all other configuration identical between baseline and candidate.
The synthetic clients have no heartbeat; use `--client_active_ttl_sec=600`
or a suitable larger value for the complete run.

```bash
MC_RPC_PROTOCOL=tcp build/mooncake-store/benchmarks/batch_put_start_rpc_bench \
  --master_server=127.0.0.1:50051 --clients=4 --batch_size=1024 \
  --warmup=10 --iterations=1000 > samples.log 2>&1
```

Each client owns a separate MasterClient/connection and runs in its own thread
within one process. `--clients` accepts 1 through 4; this simulates concurrent
clients, not model tensor-parallel ranks. `--batch_size` accepts 1 through 1024.
Keys are 64 bytes, objects are 256 KiB and each client mounts one 512 MiB logical
segment. Segment addresses are synthetic and must never be used for data
transfers. Use a dedicated Master, separate from real data workloads.

The tool checks response count, replica type/size and revoke success, and exits
nonzero on failure. One JSON line per rank contains `samples_us`: microseconds
per batch RPC, not per key. Exclude warmups, retain spikes, report mean/P95/P99
and paired round results. Use the same client binary for both Masters and
alternate their order across rounds. Preserve source revisions, configuration
and binary/library identities.

The eligible fast path uses offset/random, one memory replica and no per-key
placement hints, preferred segment, same-node preference or additional storage
replicas. Unsupported configurations retain ordinary per-key allocation.
This control-only benchmark does not establish complete Store write or model
performance. Use `master_bench --operation=BatchPut` for complementary control
throughput and `store_kv_bench.py --scenario verify_write` for actual data
correctness.
