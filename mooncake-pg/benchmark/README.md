# mooncake-pg pgbench

Python benchmark harness for mooncake-pg with nccl-tests style CLI and output.

## Quick Start (CPU)
```
PYTHONPATH=mooncake-pg \
python mooncake-pg/benchmark/pgbench.py \
  --collective all_reduce --backend mooncake-cpu --device cpu -g 2 -b 256 -e 256 -n 2 -w 1 -c 1
```

## Quick Start (CUDA)
```
PYTHONPATH=mooncake-pg \
python mooncake-pg/benchmark/pgbench.py \
  --collective all_reduce --backend mooncake --device cuda -g 8 -b 8 -e 128M -f 2
```

### GPU collective algorithm policy

The Coordinator reads `MOONCAKE_PG_COLLECTIVE_ALGORITHM` at startup. Set it on
all launched benchmark workers so the Coordinator receives the selection:

```bash
MOONCAKE_PG_PREFERRED_GPU_COLLECTIVE_BACKEND=new \
MOONCAKE_PG_COLLECTIVE_ALGORITHM=tree \
PYTHONPATH=mooncake-pg \
python mooncake-pg/benchmark/pgbench.py \
  --collective all_reduce --backend mooncake --device cuda -g 4 -b 8 -e 128M -f 2
```

With the new backend, an unset, empty, or `auto` value defaults to Ring for
AllReduce and AllGather. For AllReduce inputs up to 512 KiB, auto selects
OneShot when every active rank supports it and every ordered pair has a
reachable, directly addressable route with native atomics.

A bare `ring`, `oneshot`, `tree`, or `twoshot` sets the AllReduce algorithm
for all sizes. To select by operation and size, use `op:algo@size`, for example
`allreduce:twoshot@4MiB,ring;allgather:oneshot@512KiB`. Operations are
`allreduce` and `allgather`. Tree and TwoShot support AllReduce only. Bounds are
inclusive and accept bytes or the suffixes `KiB`, `MiB`, and `GiB`. The
smallest matching bound takes priority. Omit `@size` to cover all remaining
sizes for an operation. Unspecified sizes above the largest explicit bound and
other operations retain the automatic policy.

Recursive doubling is an opt-in, AllGather-only algorithm. Use
`allgather:recursive_doubling` to select it for all sizes. The bare
`recursive_doubling` name is rejected. To limit it to small messages, use
`allgather:recursive_doubling@<size>`. The inclusive bound counts the bytes
contributed by one rank, and sizes above the bound retain the default Ring
policy. Recursive doubling uses one CTA below 16 KiB per rank. For larger
messages, it partitions each rank's contribution across channels based on
message size and the shared workspace available to the active group. All
participating ranks must advertise the same recursive-doubling endpoint
version. The multi-channel layout uses endpoint version 2. Choose a bound from
measurements on your workload.

`MOONCAKE_PG_COLLECTIVE_ALGORITHM` applies only to groups that select the new
GPU backend; legacy GPU groups log a warning and ignore it, and CPU groups are
unaffected. Every active rank must support each algorithm in the effective
policy. OneShot and TwoShot also require reachable, directly addressable routes
with native atomics in both directions. The selected backend and algorithms are
locked when a group becomes ready; later joiners must satisfy them to activate.
Changing the environment of an existing Coordinator does not change its policy.

Tree uses a single NCCL-style binary tree and the shared Simple protocol. Its
CUDA Graph keeps a fixed kernel and reads the latest plan on compatible
membership changes within the communicator capacity. Captured input addresses,
count, dtype/op and algorithm remain fixed; changing them requires recapture.
A failed AllReduce can partially overwrite output and is not retried or rolled
back automatically. Restore input before replaying after failure.

For C API users, set `preferredGpuCollectiveBackend` to
`mooncakePgGpuCollectiveBackendNew` in the existing comm config; its initializer
continues to default to legacy. No public C API signatures or config fields
were added for Tree.

Set `MOONCAKE_PGTEST_DEVICE_FILTERS=mlx5_1,mlx5_2,...` to explicitly set HCA whitelist.

## Notes
- Single-node only (v1). Use `-g/--ngpus` as local ranks when spawning.
- Dtypes align with nccl-tests; use `-d all` to sweep supported types.
- Sizes accept suffixes like `K`, `M`, `G` (e.g., `-b 8 -e 128M -f 2`).
- Size/count columns are always human-readable.
- Unsupported collectives are ignored (not implemented).
- JSON output (`-J`) is not supported yet.
- Supported backends: `mooncake`, `mooncake-cpu`, `nccl`, `gloo`.

## P2P Regular-k Bench

Use `p2p_regular_k_bench.py` for pure P2P traffic tests with configurable
regular-k topology (each rank sends to `+1..+k` peers and receives from
`-1..-k` peers modulo world size).

### Quick Start (CPU)
```
PYTHONPATH=mooncake-pg \
python mooncake-pg/benchmark/p2p_regular_k_bench.py \
  --backend mooncake-cpu --device cpu -g 8 -k 2 --tensor-bytes 4M -w 5 -n 30
```

### Quick Start (CUDA)
```
PYTHONPATH=mooncake-pg \
python mooncake-pg/benchmark/p2p_regular_k_bench.py \
  --backend mooncake --device cuda -g 8 -k 3 --tensor-bytes 8M -w 10 -n 50
```

### Output
- `lat_mean_us`, `lat_p50_us`, `lat_p95_us`, `lat_p99_us`
- `rank_bidir_GBps`: per-rank bidirectional bandwidth
- `cluster_bidir_GBps`: aggregate bidirectional bandwidth over all ranks
