# SSD GDS (GPU Direct Storage) Offload

## Overview

The GDS read path extends [SSD offload](ssd-offload.md) by loading a local
SSD replica into registered GPU buffers through cuFile. Enable reads with
`MOONCAKE_ENABLE_GDS_READ=1`. GPU GDS writes are disabled by default, including
when the legacy `MOONCAKE_ENABLE_GDS=1` flag is set.

PUT keeps the ordinary path: GPU → Store RAM, followed by background RAM →
SSD offload. PUT completion therefore does not wait for an additional GDS
write of the caller's GPU buffer. The ordinary SSD writer retains record CRCs.

This is an experimental read integration. Functional validation and serving
benchmarks are separate: successful cuFile calls can use compatibility mode
and do not establish direct DMA or a latency/throughput improvement.

## How It Works

### Hardware constraint: co-location

The requester must be on the same host as the Store owner and have access to
the same `kv_cache.data` file. They may run in different processes and have
different RPC endpoints. File paths are configured locally; the requester
does not open a path supplied by an RPC response.

Cross-host reads and unavailable GDS use the existing SSD → Store RAM →
requester GPU path. The normal Transfer Engine transport remains necessary
for PUT and fallback reads.

### Read path

For a GPU GET from a separate Store process:

1. The existing replica metadata supplies the owner's offload RPC endpoint.
2. `acquire_local_disk_read` resolves the tenant-scoped keys and expected
   sizes. The owner retains each allocation and the data-file reference and
   returns an opaque read ID, host boot ID, file device/inode, and record offsets.
3. The requester verifies the host and its already-opened file identity.
   `ReadRecord` validates each record header/key/size, then calls synchronous
   `cuFileRead` into the supplied GPU slices. Adjacent destination slices are
   coalesced within a record; nonadjacent slices are read separately.
4. After all submitted I/O has drained, `complete_local_disk_read` releases
   the retained references. The owner validates the backend generation before
   acknowledging success. A destructive reset or owner restart invalidates
   outstanding reads.
5. GET succeeds only after the reads and owner acknowledgement succeed.
   Otherwise it retries through the existing RAM path, or returns an error
   if that retry also fails. Partially read GPU bytes must not be consumed
   until GET completes successfully.

Same-process GPU reads use the same validation and completion path, with
local acquire/complete calls instead of RPCs. CPU destinations keep
using ordinary file I/O. No vLLM scheduler change is required: the caller
provides GPU destination buffers and waits for the existing GET completion.

### Buffer registration

The context caches cuFile registrations, preferring the containing GPU
allocation when its bounds are available. A smaller slice at the allocation
base reuses the existing registration. `unregister_buffer` drains context I/O
and evicts overlapping registrations before Transfer Engine unregistration.
Callers must unregister buffers before freeing or recycling their storage and
must not free a buffer while a GET using it is outstanding.

Record I/O, registration replacement, and teardown are serialized per GDS
context in this iteration. This bounds in-flight device I/O and prevents
registration eviction during a read. It may limit throughput; benchmarking
must measure that cost before introducing concurrent submission.

### Write modes: standalone vs. separated store

The draft's GPU write paths remain available only with the explicit
`MOONCAKE_ENABLE_GDS_WRITE=1` opt-in. Standalone mode uses `DirectGdsOffload`;
separated Store mode uses reserve/write/complete RPC coordination and
`MOONCAKE_GDS_STORE_SERVICE_ADDR`. Both participating processes must enable
writes for the reservation protocol. These experimental write paths have
separate completion and buffer-lifetime concerns and are outside the
read-focused functional validation. Keep writes disabled for read experiments.

### Vendor abstraction

`GdsDeviceOps` isolates vendor APIs. NVIDIA cuFile is implemented; the other
vendor implementations are stubs. Builds without a usable GDS implementation
return `GDS_NOT_AVAILABLE` and retain the ordinary offload/reload path.

### Backend support

Only `offset_allocator_storage_backend` implements the retained-offset read
protocol. The Store owns its allocator and key index. A read-only requester
opens the existing data file without creation/truncation and does not recover,
remove, or checkpoint the owner's metadata, or mount another Store disk segment.

## Usage

### Build

```bash
cmake -S . -B build -DUSE_CUDA=ON -DUSE_GDS_BACKEND=ON
cmake --build build -j
```

Install the matching CUDA/cuFile userspace libraries and GDS driver. This
implementation's NVIDIA availability probe requires an `nvidia-fs` device
node. Consult the [NVIDIA GDS troubleshooting guide](https://docs.nvidia.com/gpudirect-storage/troubleshooting-guide/index.html)
for supported filesystems, devices, and how to distinguish direct and
compatibility I/O.

### store_service

Start the ordinary SSD offload service first, with the offset allocator backend:

```bash
export MOONCAKE_ENABLE_GDS_WRITE=0
export MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=offset_allocator_storage_backend
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/mnt/nvme/offload
export MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=96636764160  # example: 90 GiB
```

The service needs `enable_ssd_offload=true`. It can export retained read
offsets without enabling cuFile in the owner process. Enable GDS reads there
only if that process also performs local GPU reads.

### Inference engine (each rank, same node)

```bash
export MOONCAKE_ENABLE_GDS_READ=1
export MOONCAKE_ENABLE_GDS_WRITE=0
export MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR=offset_allocator_storage_backend
export MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/mnt/nvme/offload
```

Engine ranks use `enable_ssd_offload=false` and typically
`global_segment_size=0`; the separate Store owns RAM and SSD capacity. Start
them after the owner has created the data file. The read path discovers the
owner through replica metadata; `MOONCAKE_GDS_STORE_SERVICE_ADDR` is not needed
for reads.

### Environment variables

| Variable | Used by | Description |
|----------|---------|-------------|
| `MOONCAKE_ENABLE_GDS_READ` | requester | Enable reads; defaults to the legacy GDS flag, otherwise off. |
| `MOONCAKE_ENABLE_GDS_WRITE` | owner + requester | Explicit experimental GPU-write opt-in; default off. |
| `MOONCAKE_ENABLE_GDS` | requester | Legacy read-enable default; does not enable GPU writes. |
| `MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR` | both | Use `offset_allocator_storage_backend`. |
| `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH` | both | Directory containing the shared data file. |
| `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES` | owner | SSD pool capacity. |
| `MOONCAKE_GDS_READ_MAX_LEASES` | owner | Maximum outstanding read batches; default 64. |
| `MOONCAKE_GDS_READ_MAX_PINNED_BYTES` | owner | Maximum retained record bytes, including headers/padding; default 64 GiB. |
| `MOONCAKE_GDS_RETRY_DRIVER` | requester | Retry driver initialization after a failed first probe. |

### Production notes

- The offload RPC handlers share the existing trusted-cluster network boundary.
- Read pins do not expire on a timer: an expired timer does not prove that a
  remote process has stopped DMA. A lost response or crashed requester can
  leave pins until owner teardown. Count and byte caps bound that capacity
  loss; subsequent reads fall back through RAM when the caps are reached.
- An owner restart that changes the data-file inode causes cached requester
  handles to fail identity checks. Reinitialize the requester to resume GDS
  reads against the new file; meanwhile ordinary reload remains the fallback.
- Use `GLOG_v=1` for acquisition/read/completion fallback reasons. C++
  `RealClient` exposes `get_gds_read_count`, `get_gds_read_bytes`,
  `get_gds_read_fallback_count`, and `get_offload_rpc_read_count` for the
  retained-offset read path. Success counts are batches, not keys. These are
  diagnostic counters, not proof of hardware-direct I/O.

## Limitations

- Same-host, shared-file access and the offset allocator backend are required.
- Record I/O is synchronous and serialized per context; cross-record batching
  and asynchronous device queues remain future performance work.
- The direct reader validates metadata but does not recompute the value CRC
  on GPU. CPU-written records still carry their CRC for recovery validation.
- Automatic reclamation of pins from crashed requesters is not implemented.
- Destination HBM must already be allocated. GDS does not remove that allocation
  requirement or implement speculative KV prefetch into Store DRAM.
- GPU-write correctness and serving performance require separate evaluation.

## Functional tests

```bash
cmake --build build --target local_disk_read_test gds_context_test gds_read_functional_test
ctest --test-dir build -R '^(local_disk_read_test|gds_context_test)$' --output-on-failure
MOONCAKE_RUN_GDS_FUNCTIONAL=1 ctest --test-dir build -R '^gds_read_functional_test$' --output-on-failure
```

The GPU test uses separate owner/requester processes, ordinary GPU PUT plus
background SSD offload, removes RAM replicas, and verifies aligned, unaligned,
and fragmented GPU reads byte-for-byte. It also forces owner pin exhaustion
and checks that the public GET API returns the same bytes through fallback.
The test also checks same-process reads and unregister waiting for an
admitted batch. Temporary test files and the owner's log are retained under the printed
`/tmp/mooncake-gds-functional-*` path for diagnosis. This test measures
correctness, not serving performance.

## Future Work

### Dedicated GDS replica

Reads currently reuse `LOCAL_DISK` replica metadata. A dedicated replica type
is optional future architecture work, not a prerequisite for this read path.
Before optimizing submission, measure cold SSD reloads and a DRAM-prefetch
baseline in an inference workload, including TTFT, GPU time, CPU time, and
verified direct-versus-compatibility I/O.
