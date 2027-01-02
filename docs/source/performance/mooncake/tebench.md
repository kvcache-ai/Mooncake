# Mooncake Transfer Engine Benchmark Tool (`tebench`) Guide

`tebench` is an end-to-end benchmarking tool for the Mooncake Transfer Engine.
It evaluates **bandwidth and latency** across different `(block_size, batch_size, concurrency)` combinations, and supports both the **classic TE** backend and the **new TENT** backend. An optional **NIXL** backend can be built in to compare against NIXL with the same workload and timing (Section 1.3).

## 1. Build and Deployment

### 1.1 Prerequisites

* A C++ toolchain capable of building the project
* Optional: GPU(s) and corresponding transport stacks (RDMA, shared memory, io_uring, etc.)

> Exact dependencies (CUDA / OFED / io_uring / etc.) depend on the transport backend being used.

### 1.2 Build with TENT Enabled

Typical out-of-tree build:

```bash
mkdir -p build
cd build
cmake .. -DUSE_TENT=ON
cmake --build . -j
```

### 1.3 Optional NIXL Backend

`--backend=nixl` runs the same workloads through [NIXL](https://github.com/ai-dynamo/nixl)
with its UCX plugin, so the results can be compared with the classic and TENT
backends row by row. It is off by default; a default build needs no NIXL
headers or libraries. To enable it, point CMake at an existing NIXL
installation, preferably in a separate build directory:

```bash
cmake -S . -B build-nixl -DUSE_TENT=ON \
  -DENABLE_NIXL_BENCH=ON -DNIXL_INSTALL_DIR="$NIXL_PREFIX"
cmake --build build-nixl --target tebench
export NIXL_PLUGIN_DIR="$NIXL_PREFIX/lib/plugins"
```

A build without `-DENABLE_NIXL_BENCH=ON` rejects `--backend=nixl` with
`Backend 'nixl' requires -DENABLE_NIXL_BENCH=ON`.

## 2. Execution Model

`tebench` runs in **two roles**:

* **Target (receiver)**: creates a memory segment and waits for connections
* **Initiator (sender)**: connects to a target and executes benchmark cases

### Role Selection

* If `--target_seg_name` is **empty** → Target mode
* If `--target_seg_name` is **set** → Initiator mode

### Backend Selection

* `--backend=classic` → classic TE implementation
* `--backend=tent` → TENT implementation
* `--backend=nixl` → NIXL with the UCX plugin (optional build, Section 5.9)

On both the target and the initiator, `--backend=classic` takes precedence
over the `MC_USE_TENT` and `MC_USE_TEV1` environment variables.

## 3. Quick Start

### 3.1 Start Target (First)

On the target machine:

```bash
./tebench \
  --seg_type=DRAM \
  --backend=tent
```

The program will print a command containing a generated segment name:

```text
To start initiators, run
  ./tebench --target_seg_name=<SEG_NAME> --seg_type=DRAM --backend=tent
Press Ctrl-C to terminate
```

Copy the printed `--target_seg_name` to the initiator side.

### 3.2 Start Initiator

On the initiator machine:

```bash
./tebench \
  --target_seg_name=<SEG_NAME_FROM_TARGET> \
  --seg_type=DRAM \
  --backend=tent \
  --op_type=read \
  --duration=5
```

### 3.3 Request Pacing

Use `--request_interval_us=<N>` to add a per-thread delay before each
transfer batch. The value is in microseconds; `0` disables pacing.

Pacing is closed loop: each thread waits the interval after its previous
transfer completes, then issues the next one. The per-thread request rate is
therefore at most `1 / (interval + transfer latency)`, not `1 / interval`, and
it drops as latency grows. The wait spins with `yield`, so each paced thread
keeps a CPU core busy, which can compete with transport polling threads.

When pacing is enabled, `Avg Lat (us)` includes the pacing gap because it is
computed from wall-clock runtime, while `Avg Tx (us)` and Tx percentiles only
measure transfer execution time.

### 3.4 MLU Device Memory

Build with `USE_TENT=ON`, `USE_MLU=ON`, `USE_CUDA=OFF` and
`BUILD_BENCHMARK=ON`. Set `NEUWARE_ROOT` to the installed Neuware SDK.
In this build, `--backend=tent --seg_type=VRAM` allocates MLU memory.
`--local_gpu_id=N` selects a visible MLU ordinal; `-1` allocates a buffer on
each visible MLU. `--seg_type_mix=dram,vram` includes both host and MLU buffers.

Start the target:

```bash
./tebench --backend=tent --metadata_type=p2p --seg_type=VRAM \
  --local_gpu_id=0 --xport_type=tcp --total_buffer_size=33554432
```

Use the printed segment name on the initiator:

```bash
./tebench --backend=tent --metadata_type=p2p --seg_type=VRAM \
  --local_gpu_id=0 --xport_type=tcp --total_buffer_size=33554432 \
  --target_seg_name=<SEG_NAME_FROM_TARGET> \
  --start_block_size=65536 --max_block_size=65536 \
  --start_batch_size=1 --max_batch_size=1 \
  --start_num_threads=1 --max_num_threads=1 \
  --check_consistency=true --duration=5
```

For separate hosts, configure `rpc_server_hostname` in `MC_TENT_CONF` with an
address reachable from the peer. MLU transfers over TCP or HP TCP use host
staging, which requires both the network transport and the MLU local-copy
transport. For VRAM or mixed DRAM/VRAM runs, an explicit `--xport_type`
also enables the MLU local-copy transport in the benchmark configuration.
`--check_consistency` performs WRITE/READ round trips and copies the
result back to host memory for comparison. For throughput measurements without
payload checks, use `--check_consistency=false --op_type=read` or `write`.

### 3.5 Intel XPU Device Memory and File Targets

Build with `USE_TENT=ON`, `USE_XPU=ON` and `BUILD_BENCHMARK=ON`, using the
Intel DPC++ compiler (`CXX=icpx`). In this build,
`--backend=tent --seg_type=VRAM` allocates XPU device memory. `--local_gpu_id`
works as in Section 3.4.

For XPU-to-XPU runs between two processes:

```bash
source /opt/intel/oneapi/setvars.sh

# Target on GPU 1
./tebench --backend=tent --seg_type=VRAM --local_gpu_id=1

# Initiator on GPU 0, using the printed segment name
./tebench --backend=tent --seg_type=VRAM --local_gpu_id=0 \
  --target_seg_name=<SEG_NAME_FROM_TARGET> --op_type=read --duration=5
```

Leave `--xport_type` empty so the engine chooses the path per request.
The engine then registers XPU buffers with every enabled transport: XPU IPC
between processes on one node, dma-buf RDMA when the NIC accepts XPU memory,
or host staging otherwise (see the XPU notes in the build guide). An explicit
`--xport_type` registers the buffer with that transport only and fails when
it cannot register XPU memory. `--seg_type_mix=dram,vram` also works with XPU
memory; the NVLink example in Section 5.8 requires CUDA.

A `file://<path>` target segment name makes the initiator transfer to and from
a local file, so no target process is needed. Create the file first; it must
cover `--target_offset` plus `max_num_threads * max_block_size *
max_batch_size` bytes. Select the file transport with `--xport_type`:

```bash
fallocate -l 1G /mnt/nvme/tebench.dat
./tebench --backend=tent --metadata_type=p2p --seg_type=VRAM \
  --local_gpu_id=0 --xport_type=iouring --total_buffer_size=268435456 \
  --target_seg_name=file:///mnt/nvme/tebench.dat \
  --start_block_size=1048576 --max_block_size=1048576 \
  --start_batch_size=1 --max_batch_size=1 \
  --start_num_threads=1 --max_num_threads=8 \
  --op_type=write --duration=10
```

To check the data, run once with `--op_type=write_seed` and then with
`--op_type=read_verify` (Section 5.4).

## 4. Output Metrics

Each output row corresponds to one benchmark configuration.

| Column         | Description                                         |
| -------------- | --------------------------------------------------- |
| `BlkSize (B)`  | Block size per request (bytes)                      |
| `Batch`        | Number of requests per submission                   |
| `BW (GB/s)`    | Throughput (total bytes / total time)               |
| `Avg Inst GB/s` | Average per-transfer instantaneous bandwidth       |
| `Avg Lat (us)` | Average wall-clock per-operation latency, including pacing or scheduling gaps (scaled by thread count) |
| `Avg Tx (us)`  | Average per-transfer execution time, excluding gaps |
| `P99 Tx (us)`  | P99 transfer latency                                |
| `P999 Tx (us)` | P999 transfer latency                               |

`BW` is the throughput of the requested workload: total bytes divided by the
pooled average worker duration of the measurement phase. It therefore includes
work done inside the loop on request, such as `--request_interval_us` pacing
and the data fill and verify of `--check_consistency`. `Avg Tx`, `P99 Tx`,
`P999 Tx`, and `Avg Inst GB/s` time only the transfer itself, from submit to
completion.

Each case warms up for `--warmup_ms` milliseconds (1000 by default) before
measurements begin. Use `--warmup_ms=0` to measure without warmup, including
the cost of the first transfer. All worker threads still synchronize before
starting the measured workload.

### 4.1 QoS Metrics Baseline

Use `--qos_classes` to partition a fixed number of worker threads into QoS
classes:

```text
name:threads:slo_us:weight[:isolated_gbps],...
```

For readability, the same contract can be supplied as JSON with
`--qos_classes_json`:

```json
[
  {"name": "foreground", "threads": 4, "slo_us": 1000, "weight": 4, "isolated_gbps": 12.5},
  {"name": "checkpoint", "threads": 12, "slo_us": 0, "weight": 1, "isolated_gbps": 10.0}
]
```

Use only one of `--qos_classes` and `--qos_classes_json`.

For example, the following closed-loop mixed workload assigns four workers to
an SLO-constrained foreground class and twelve workers to a best-effort
checkpoint class:

```bash
./tebench \
  --target_seg_name=<SEG> \
  --backend=tent \
  --start_num_threads=16 \
  --max_num_threads=16 \
  --qos_classes=foreground:4:1000:4:12.5,checkpoint:12:0:1:10.0 \
  --qos_link_capacity_gbps=25 \
  --qos_output_jsonl=qos-results.jsonl
```

The class thread counts must add up to the fixed `start_num_threads` value.
An `slo_us` of zero marks a best-effort class. The SLO is a reporting threshold:
QoS baseline mode measures whether each completed transfer meets it, without
changing request scheduling policy on either backend.

The human-readable summary and the optional versioned JSONL record report:

| Metric | Definition |
| ------ | ---------- |
| `slo_attainment` | Fraction of completed batches whose measured end-to-end transfer time is at most `slo_us` |
| `p99_us` | P99 end-to-end batch transfer latency for the class |
| `goodput_gbps` | Class throughput multiplied by SLO attainment; best-effort classes use attainment 1 |
| `weighted_goodput_gbps` | Sum of `weight × goodput_gbps` |
| `jain_fairness` | Jain index over per-class `throughput_gbps / weight` |
| `isolation_leakage` | `max(0, 1 - mixed_throughput / isolated_throughput)` |
| `total_utilization` | Aggregate measured throughput divided by `qos_link_capacity_gbps` |

Isolation leakage requires a matching class-only baseline, supplied as the
optional fifth class field. Total utilization requires
`--qos_link_capacity_gbps`. Missing baselines are emitted as `N/A` in text and
`null` in JSON rather than being inferred from the mixed run. Run isolated and
mixed cases with the same block size, batch size, transport, memory type, and
host pair. JSONL records retain `isolated_throughput_gbps` and
`link_capacity_gbps` alongside the derived values so every metric can be
recomputed from one record.

### 4.2 Mixed Foreground/Background Traffic

The QoS class flags above use one block size, batch size, and request intent for
all workers. Use `--workload_classes_json` when classes must generate different
transfer shapes concurrently, for example latency-sensitive reads competing
with a bulk KV migration:

```bash
./tebench \
  --target_seg_name=<SEG> \
  --backend=tent \
  --start_num_threads=8 \
  --max_num_threads=8 \
  --workload_classes_json='[
    {"name":"foreground","threads":2,"block_size":4096,"batch_size":1,
     "intent_type":"foreground_get","deadline_us":250,"slo_us":300,"weight":4},
    {"name":"migration","threads":6,"block_size":4194304,"batch_size":2,
     "intent_type":"migration","slo_us":0,"weight":1}
  ]' \
  --qos_link_capacity_gbps=25 \
  --qos_output_jsonl=mixed-traffic.jsonl
```

This mode runs one fixed workload instead of sweeping the global block and
batch size flags. Class thread counts must add up to the fixed benchmark thread
count. `deadline_us` is optional and controls TENT deadline tagging;
`slo_us` remains the independent reporting threshold. Per-class
`transferred_bytes` is included in text and JSONL output so throughput is
computed from each class's actual transfer size.

`--workload_classes_json` is mutually exclusive with `--qos_classes`,
`--qos_classes_json`, the global `--tent_intent_type`, `--deadline_us`, and
`--deadline_tight_threads`. Non-default per-class intents and deadlines require
the TENT backend.

### 4.3 Per-Target Metrics

Multi-target runs print one `[target-summary]` line per target. Use
`--result_output_jsonl=<path>` to also append a schema-versioned JSON record for
each benchmark configuration. The record keeps the aggregate operation, byte,
and throughput totals plus each target's segment name, assigned thread count,
completed operations, transferred bytes, throughput, and latency distribution.
The aggregate throughput uses the pooled average worker duration, matching the
existing `BW (GB/s)` table calculation.

Targets with no assigned worker are retained with zero-valued metrics. This
makes an under-provisioned run (`threads < targets`) visible instead of silently
dropping targets from the result.

### 4.4 Submit/Wait Split Log

`Avg Tx` is submit plus completion wait in one timer. To separate those
phases, pass `--split_output_jsonl=<path>` on the **initiator**. Default is
empty: the transfer loop is unchanged, with no extra clocks or I/O.

With split logging enabled, each completed non-parallel batch appends one JSON line:

```json
{"block_size":4096,"batch_size":1,"warmup":false,"submit_us":2.613,"wait_us":10.874,"polls":901}
```

| Field | Meaning |
| ----- | ------- |
| `block_size`, `batch_size` | Shape of the transfer, identifying the sweep point |
| `warmup` | `true` for transfers in the configured warmup before measurement |
| `submit_us` | Time in `submitTransfer`, in microseconds with ns precision |
| `wait_us` | Time from submit return until the batch reports COMPLETED, in microseconds with ns precision |
| `polls` | Number of status polls in that wait |

For ordinary batches, Classic and TENT start timing after batch allocation and
request construction and record completion before logging or releasing the
batch. To reproduce Tx percentiles, exclude warmup rows and compute percentiles
of the per-row sums of `submit_us + wait_us`. Buffered log writes can still
delay the next batch, increasing `Avg Lat` and reducing `BW`.

Batches accepted for parallel submission use one timer for the entire parallel
call, including sub-batch setup and cleanup. Their submit and wait phases can
overlap, so they emit no split row. Batches below the parallel threshold use
ordinary timing. Neither `wait_us` nor table `BW` measures an application's
poll interval.

```bash
./tebench \
  --target_seg_name=<SEG> \
  --backend=classic \
  --op_type=read \
  --split_output_jsonl=submit-wait.jsonl
```

### 4.5 Cold Path

The table reports steady state only. `--cold_path` instead measures the
one-off costs of a process once and prints them as a single `[cold]` line:

```text
[cold] role=initiator engine_init_us=... alloc_us=... register_us=... open_segment_us=... first_us=... second_us=... steady_batches=... steady_p50_us=... first_minus_steady_us=... unregister_us=... free_us=...
```

| Field | Meaning |
| ----- | ------- |
| `engine_init_us` | Creating and initializing the transfer engine |
| `alloc_us`, `register_us` | Allocating the buffers and registering them, summed over buffers. DRAM pages are first touched on their NUMA node during allocation, so registration does not include page faults |
| `open_segment_us` | Opening the target segments and reading their buffer lists |
| `first_us`, `second_us` | The first and second transfer to the target |
| `steady_batches`, `steady_p50_us` | Transfers and their median after `--warmup_ms`, over `--duration` seconds |
| `first_minus_steady_us` | `first_us` minus `steady_p50_us`, the one-off cost of the first transfer |
| `unregister_us`, `free_us` | Unregistering and freeing the buffers when the process exits. With Classic TE shared-memory buffers, `freeSharedMemory` does both, so `unregister_us` is 0 and `free_us` includes unregistration |

With a single target, the initiator uses one thread. Section 4.6 covers several
targets. The initiator uses `--start_block_size` and `--start_batch_size`, and
requires `--op_type=read` or `write` and a positive
`--duration`. It rejects `--check_consistency`, `--target_access=random`, QoS
and workload classes, `--deadline_us`, `--deadline_tight_threads`,
`--request_interval_us`, `--tent_intent_type`, `--result_output_jsonl` and
`--qos_output_jsonl`. The target
prints its setup and teardown phases as one `role=target` line when it exits.
A run that fails prints no `[cold]` line. Start a new target for every run to
measure the first transfer to a new peer. Combine with
`--split_output_jsonl` to split each transfer, including the first, into
submit and wait.

```bash
./tebench --backend=tent --total_buffer_size=1073741824 --cold_path
./tebench --target_seg_name=<SEG> --backend=tent --op_type=write \
  --total_buffer_size=1073741824 --cold_path
```

### 4.6 Connecting to Many Peers at Once

`--cold_path` with several targets in `--target_seg_name` measures how long it
takes to connect to all of them at the same time. The initiator uses one thread
per target, and every thread makes its first transfer at once. The `[cold]` line
then has these fields in place of the single-target transfer fields:

| Field | Meaning |
| ----- | ------- |
| `connecting_targets`, `failed_targets` | Targets connected to at the same time, and how many of their first transfers failed |
| `connect_all_us` | Time until the last first transfer finished, whether it succeeded or failed |
| `first_p50_us`, `first_p99_us`, `first_max_us` | Distribution of the successful first transfers over the targets |
| `connected_targets`, `connected_failed_targets` | Value of `--cold_connected_targets`, and how many of those targets had a failed transfer while the others connected; these fields and the next two rows appear only when it is set |
| `connected_before_p50_us`, `..._p99_us`, `..._max_us` | Transfer latency to the already connected targets before the others connect, over `--duration` seconds after `--warmup_ms` |
| `connected_during_p50_us`, `..._p99_us`, `..._max_us` | The same for the successful transfers while the others connect; left out if there were none |

A target that fails while the others connect does not stop them. The line is
still printed, and the initiator exits with an error. The connections stay open
and idle for `--duration` seconds before the initiator exits.

**One initiator, many targets**

```bash
./tebench --target_seg_name=<SEG_A>,<SEG_B>,<SEG_C> --backend=tent \
  --op_type=write --cold_path
```

**Effect on connected peers.** `--cold_connected_targets=<N>` connects to the
first `N` targets beforehand and keeps transferring to them while the others
connect. `N` must be smaller than the number of targets. If one of them already
fails before the others start to connect, the run ends without a `[cold]` line.

```bash
./tebench --target_seg_name=<SEG_A>,<SEG_B>,<SEG_C> --backend=tent \
  --op_type=write --cold_path --cold_connected_targets=1
```

**Many initiators, one target.** Give every initiator the same
`--cold_start_at_ms`, a Unix time in milliseconds. Each one sets itself up, waits
for that time and then connects. It reports the fields above even with a single
target. Choose a time late enough for every initiator to be ready: one that is
not ready in time exits with an error. With `--cold_connected_targets`, getting
ready also takes `--warmup_ms` plus `--duration`. Initiators on different hosts need
synchronized clocks. `--duration` must be longer than connecting takes, so that
no initiator closes its connection while others are still connecting.

```bash
START=$(( $(date +%s%3N) + 5000 ))
for i in $(seq 16); do
  ./tebench --target_seg_name=<SEG> --backend=tent --op_type=write \
    --total_buffer_size=16777216 --cold_path --cold_start_at_ms=$START &
done
wait
```

Every thread polls for its own completion, so use a machine with more free cores
than targets, or the result includes waiting for a core.

## 5. Runtime Configuration

This section summarizes the key runtime options that control workload behavior,
resource usage, and backend selection.

### 5.1 Workload Mode (`--op_type`)

Controls the transfer pattern executed by the initiator:

* `read`        — repeated READ transfers
* `write`       — repeated WRITE transfers
* `mix`         — alternating WRITE followed by READ (both recorded)
* `write_seed`  — seed remote buffers with a deterministic pattern
* `read_verify` — read back and verify the seeded pattern

Example:

```bash
--op_type=write
```

### 5.2 Data Consistency Check (`--check_consistency`)

When enabled, the benchmark runs and reports `mix` mode, including when
`--op_type=read` or `--op_type=write` is requested. The `op_type` field in
`--result_output_jsonl` records this effective mode. Both WRITE and READ
batches contribute latency samples and transferred bytes:

* Source buffers are filled with a known pattern before WRITE
* Data is READ back and verified on the initiator

Example:

```bash
./tebench --target_seg_name=<SEG> --op_type=mix --check_consistency=true
```

> Consistency checking introduces CPU-side overhead and should be disabled for pure performance measurements.

### 5.3 Notification Feature (`--notifi`)

When enabled, the benchmark sends a notification message along with each transfer batch:

* The notification contains the `target_addr` as the message payload
* The peer can verify the notification was received correctly by checking the message
* Useful for testing notification delivery and end-to-end communication

Example:

```bash
./tebench --target_seg_name=<SEG> --notifi=true
```

> This feature is primarily for testing notification mechanisms. The notification message contains the target address for verification purposes.

### 5.4 Segment, Concurrency, and Memory Layout

**Segment and role**

* `--seg_name` : local segment name (typically left empty)
* `--seg_type` : `DRAM | VRAM` (default: `DRAM`)
* `--seg_type_mix` : comma-separated segment types for mixed DRAM+VRAM runs,
  e.g. `dram,vram`. When set, the target registers buffers of each listed
  type in one segment, and initiator threads round-robin across them so a
  single tebench process drives traffic over multiple memory types
  concurrently. TENT trims spaces, tabs, CR and LF around each type and
  skips empty entries. An empty list falls back to `--seg_type`.
  See Section 5.8 for transport configuration examples.
* `--target_seg_name` : target segment name (empty → Target mode).
  A comma-separated list enables multi-target initiator mode, and worker
  threads are distributed across all listed target segments.

**Scan ranges**

* `--total_buffer_size` : total buffer limit (bytes)
* `--start_block_size`, `--max_block_size` : block size sweep (powers of two)
* `--start_batch_size`, `--max_batch_size` : batch size sweep (powers of two)
* `--start_num_threads`, `--max_num_threads` : thread sweep (powers of two)
* `--duration` : measurement time per case (seconds)
* `--warmup_ms` : warmup time per case (milliseconds; default 1000, 0 disables)

Each thread owns one fixed region in its local buffer and one in its target
buffer, sized for the largest operation (`max_block_size × max_batch_size`, or
`--target_window_size` on the target side; see Section 5.5 for which buffer a
thread uses). A test case is skipped when some thread's region does not fit in its local
buffer (`--total_buffer_size`) or its target buffer (the buffer length after
`--target_offset`, and `--target_range_size` if set). Because the layout only
depends on the thread count, all block and batch sizes of a thread count either
run or are skipped together. If every case is skipped, tebench exits
with an error so that a misconfigured run does not look like a pass.

**Multi-target initiator**

Use a comma-separated `--target_seg_name` value when one initiator process
should send traffic to multiple target segments:

```bash
./tebench \
  --backend=tent \
  --metadata_type=p2p \
  --target_seg_name=<SEG_A>,<SEG_B>,<SEG_C> \
  --op_type=read \
  --start_num_threads=3 \
  --max_num_threads=3
```

Thread `i` selects target `i % target_count`. Within the selected target, the
local target-thread index is `i / target_count`, so increasing the thread count
spreads traffic across targets before advancing to the next buffer slot inside
each target. `--target_gpu_id` shifts the per-target buffer slot and does not
change the target selection order.

For multi-node benchmarks, tebench intentionally stays at the endpoint level:
each process publishes its own segment, and an external launcher decides which
target segment list each initiator receives. This keeps M-to-N, fan-out,
incast, and all-to-all topologies as different launch configurations over the
same comma-separated `--target_seg_name` primitive.

For multiple initiator processes sharing the same target segment, use
`--target_offset` and `--target_range_size` to partition the remote address
space. The range size is relative to each initiator; tebench also validates that
`target_offset + relative_offset + transfer_size` stays inside the actual target
buffer.

```bash
# Initiator 0 uses [0, 512MiB)
./tebench --target_seg_name=<SEG> --target_offset=0 --target_range_size=536870912

# Initiator 1 uses [512MiB, 1GiB)
./tebench --target_seg_name=<SEG> --target_offset=536870912 --target_range_size=536870912
```

By default every operation of a thread uses the same target offset. That
suits memory targets and isolating transport overhead, but on file targets
the results depend heavily on the storage device: repeated writes to the
same blocks can hit a device rewrite penalty, and repeated reads can be
served from the device's cache. Use `--target_access=random` for results
comparable with storage benchmarks that use random offsets. It cannot be
combined with `write_seed` / `read_verify`.

Each thread owns its own region of the target, its window. Thread `i`'s
window starts at `i x window size`, so threads never touch each other's
blocks. With `random`, each operation (block size x batch size bytes) goes
to a random operation-aligned offset in the window, never the same one twice
in a row. Set the window with `--target_window_size`, normally the file size
divided by the thread count; it must be a multiple of 4096 (file targets
use `O_DIRECT`), at least `max_block_size x max_batch_size`, and is accepted
only with `random`.
Without it, the window is `max_block_size x max_batch_size` bytes, which at
the largest block and batch size holds a single operation, so the offset
stays fixed. `fixed` mode is unchanged: one offset per thread, spaced
`max_block_size x max_batch_size` apart.

```bash
# 8 threads, random 4 KiB writes across a 1 GiB file:
# window = 1 GiB / 8 = 128 MiB = 134217728 bytes, 32768 slots of 4 KiB
./tebench --target_seg_name=file:///path/to/file --op_type=write \
  --start_num_threads=8 --max_num_threads=8 --start_block_size=4096 \
  --max_block_size=4096 --target_access=random --target_window_size=134217728
```

For read-only verification with multiple readers, first write deterministic data
using `--op_type=write_seed`, then run readers with `--op_type=read_verify`
against the same target range. `read_verify` performs pure READs and validates
the local buffer without modifying the remote data. Do not combine these modes
with `--check_consistency`; `--check_consistency` remains the existing
WRITE→READ self-check mode.

#### Discrete address layouts

By default each batch covers adjacent blocks on both sides, so coalescing
engines (such as TENT) merge the batch into one run. Use `--addr_layout` to
split a batch into contiguous runs separated by one empty gap block:

* `""` or `contiguous` (default): single contiguous run
* `uniform:<N>`: `N` equal runs (`1 <= N <= batch_size`)
* `skewed:<N>`: one large run plus `N - 1` single-block runs
* `random:<N>[:<seed>]`: `N` deterministic random runs (default seed `0`)
* `<r1>,<r2>,...`: explicit positive run lengths summing to `batch_size`

Buffer spans and `--target_window_size` minimum checks include gap blocks,
while throughput and latency metrics count only payload bytes.

```bash
./tebench --target_seg_name=<SEG> --backend=tent --op_type=read \
  --start_block_size=4096 --max_block_size=4096 \
  --start_batch_size=64 --max_batch_size=64 --addr_layout=skewed:8
```

#### Replay a WRITE batch with independent offsets

Use `--write_layout=FILE` on the initiator when source and target blocks
have different gaps or when lengths vary within one batch. For example,
these two adjacent source ranges leave a gap on the target:

```bash
printf '0,0,32768\n32768,4128768,98304\n' > batch.csv
./tebench --backend=classic --xport_type=tcp --target_seg_name="$SEG" \
  --op_type=write --write_layout=batch.csv --check_consistency
./tebench --backend=classic --xport_type=tcp --target_seg_name="$SEG" \
  --op_type=write --write_layout=batch.csv --warmup_ms=100 --duration=2
```

Start a matching DRAM target first and set `SEG` to its segment name.
For TENT use `--backend=tent` at both ends. Each row contains exactly three
unsigned decimal byte counts: `source_offset,target_offset,length`. Omit
headers, blank lines and absolute addresses. Lengths must be positive, ranges
must fit the respective buffers, and overlaps on either side are rejected.
Offsets are relative to the selected buffers, after `--target_offset` on
the target. The file specifies one nonempty batch in submission order.

The default (empty path) retains the block and batch sweeps. A file replaces
both sweeps and requires one worker, one fixed target, `--op_type=write` and
a single segment type. Omit `--addr_layout`, cold path, QoS/workload classes,
deadlines and JSONL outputs. Transport alignment requirements still apply.

* `--check_consistency` runs one untimed DRAM check. **Use a dedicated
  target range:** it initializes the entire target span, including holes,
  writes the batch, then reads back sequentially to check data and gaps.
  Verification traffic can far exceed the payload for sparse layouts.
* Without the check, tebench repeats the batch for warmup and measurement.
  `explicit` in the block-size column means the file supplies each length.
  Bandwidth counts only `payload_bytes` per batch. Here that is 131072 bytes;
  the source and target spans are 131072 and 4227072 bytes respectively.

#### Multi-node orchestration

`benchmark/scripts/run_tebench_multinode.sh` launches targets and initiators
over SSH, discovers the target segment names, releases all initiators from a
start barrier, and collects each process's log and result JSONL.

The script is an orchestration layer over the existing endpoint-level
multi-target interface. It does not add a new `peer` mode to `tebench`; an
all-to-all node runs separate target and initiator processes. Weighted targets,
hotspot routing, and arbitrary custom target plans remain outside this
launcher's scope.

Every host must provide Bash and `setsid`, and the same absolute `tebench` path
must exist on each host. The launcher host also needs Python 3 to combine
results. SSH public-key authentication and host-key verification
must already be configured. Use the literal host name `local` for a role that
should run without SSH.

`--env` entries are passed unchanged to every host. For per-host settings such
as `rpc_server_hostname` or `topology/rdma_whitelist`, place a host-local TENT
config file at the same path on each host and pass `--env=MC_TENT_CONF=<path>`.

```bash
./mooncake-transfer-engine/benchmark/scripts/run_tebench_multinode.sh \
  --topology=m2n \
  --targets=target-a,target-b \
  --initiators=initiator-a,initiator-b \
  --tebench=/opt/mooncake/bin/tebench \
  --backend=tent \
  --xport-type=rdma \
  --num-threads=4 \
  --duration=30 \
  --range-policy=per_initiator
```

Supported topologies are:

| Topology | Target plan |
| -------- | ----------- |
| `fanout` | One initiator accesses every target. |
| `incast` | Every initiator accesses one target. |
| `m2n` | Every initiator accesses every target. |
| `all_to_all` | Every node publishes a segment and accesses every other node. |

Use `--range-policy=per_initiator` when multiple writers share a target. The
script divides `--total-buffer-size` into non-overlapping ranges and passes the
corresponding `--target_offset` and `--target_range_size` to each initiator.
`--range-policy=shared` leaves every initiator on the same range and is useful
for read-only fan-out or incast measurements.

`--verify-data` runs two synchronized phases while the targets stay alive:
`write_seed` followed by `read_verify`. This validates the same deterministic
target ranges used by the performance run without relying on application data.

Use `--dry-run` to validate topology expansion, target lists, thread counts,
and range assignments without connecting to any host. Each run stores logs and
per-target JSONL files under a new local `tebench-multinode-*` directory.
The directory also contains `results.json`, a single JSON object with
`schema_version`, `run_id`, `topology`, `backend`, and a `results` array.
Each entry identifies the `host`, `phase`, `initiator_index`, and `exit_code`,
and includes the original JSONL objects in `records`, preserving all per-target
metrics. Failed runs include available records; an unavailable exit code is
`null`. Invalid JSON causes collection to fail instead of publishing a partial
summary. Original logs and JSONL files are retained.
An existing run directory is rejected; use a new `--run-id` when rerunning with
`--keep-remote`.

---

### 5.5 GPU Affinity

* `--local_gpu_id`  : initiator GPU; `-1` allocates a buffer on every GPU
* `--target_gpu_id` : first target buffer used, as an index into the target's
  buffer list

Worker thread `i` uses local buffer `i % local_buffers` and target buffer
`(target_gpu_id + i / target_count) % target_buffers`.

---

### 5.6 Backend, Transport, and Metadata

**Backend**

* `--backend` : `classic | tent | nixl` (default: `tent`; `nixl` requires
  `-DENABLE_NIXL_BENCH=ON`, see Section 5.9)

**Transport and Scheduling**

* `--xport_type` : selects the benchmark transport — `rdma`, `tcp`, `hp_tcp`,
  `shm`, `mnnvl`, `nvlink`, `gds`, `iouring`, `ub`, `sunrise_link`, `mpcomm`,
  `flagcx`, `efa`, or `fabric` — and disables the other selectable transports on
  TENT. MLU VRAM runs also enable the local-copy transport needed for host
  staging. Empty means no transport is explicitly enabled or disabled by tebench
  — the engine reads the transport enable list from the `MC_TENT_CONF` config
  file (see Section 5.8 for multi-transport scenarios).
  On `--backend=classic`, `--xport_type` is used for `shm`, `flagcx`, `efa`, and
  (with `--use_hugepage`) `rdma`. For Linux classic SHM, DRAM buffers come from
  POSIX shm and are placed via `CpuAffinityGuard`, best-effort
  `numa_tonode_memory()`, and `firstTouchPages()` before registering
  `cpu:<node>`.
* `--tent_transport_hint` : (TENT only) per-request `transport_hint` (`unspec`
  by default; accepts `rdma`, `tcp`, `hp_tcp`, `shm`, `nvlink`, `gds`,
  `io_uring`, `mnnvl`, `ascend`, `ub`, `sunrise_link`, `mpcomm`, `fabric`).
* `--tent_intent_type` : attach a standard transfer intent to every request,
  such as `foreground_get`, `background_prefetch`, or `checkpoint`. This is
  useful for validating intent-specific transport and QoS policy selection.
* `--deadline_us` : (TENT only) relative per-transfer deadline in microseconds
  for tight worker threads (`0` disables deadline tagging). Mutually exclusive
  with `--workload_classes_json`.
* `--deadline_tight_threads` : (TENT only) workers `[0, N)` that carry
  `--deadline_us`; remaining workers have no deadline. Mutually exclusive with
  `--workload_classes_json`.
* `--deadline_bw_arbitration` : (TENT only) enable deadline-aware RDMA
  bandwidth arbitration (`transports/rdma/deadline_bw_arbitration`).
* `--local_numa_id` : (TENT only) NUMA node for local DRAM buffers (`-1`
  allocates on all configured nodes; non-negative allocates one buffer on that
  node).
* `--use_hugepage` : (classic DRAM) SHM allocates on hugetlbfs; RDMA allocates
  with `MAP_HUGETLB` (no 4K fallback). Length must be a multiple of
  `--hugepage_size`.
* `--hugepage_size` : hugepage size (`2MB`, `512MB`, `1GB`, or byte count; `0`
  defaults to `2MB` when `--use_hugepage` is set).
* `--hugetlbfs_path` : classic SHM hugepage mount path (empty uses size-specific
  default such as `/dev/hugepages`).

**Metadata service**

* `--metadata_type` : `p2p | etcd | redis | http` (default: `p2p`)
* `--metadata_url_list` : comma-separated URLs (ignored in `p2p` mode)
* `--rpc_server_port` : RPC server port used for `p2p` metadata service (`0` = auto-select)

### 5.7 QoS Reporting

* `--qos_classes` : class/thread/SLO/weight contract described in Section 4.1
* `--workload_classes_json` : class-specific transfer shape, intent, deadline,
  and QoS contract described in Section 4.2
* `--qos_link_capacity_gbps` : measured usable link capacity in decimal GB/s
* `--qos_output_jsonl` : append one schema-versioned JSON object per benchmark
  configuration
* `--result_output_jsonl` : append aggregate and per-target metrics for each
  benchmark configuration
* `--split_output_jsonl` : initiator-only per-transfer submit/wait JSONL
  described in Section 4.4; empty disables it

QoS mode intentionally requires a fixed thread count. Sweep offered load by
running explicit cases with different class thread allocations so every output
record has an unambiguous workload contract.

### 5.8 Mixed DRAM+VRAM and Multi-Transport

By default, tebench allocates buffers of a single `--seg_type`.
`--seg_type_mix=dram,vram` allocates both host and device buffers. In a
`USE_MLU` build, combine it with `--xport_type=tcp` or `hp_tcp` to transfer
both memory types using host staging for MLU buffers; see Section 3.4.

The following CUDA example uses SHM for DRAM→DRAM and NVLink for VRAM→VRAM
within one process. It requires `USE_CUDA=ON` and enables multiple transports
through `MC_TENT_CONF`:

1. **Enable multiple transports via `MC_TENT_CONF`** — point it at a JSON
   config file (or inline JSON string) that enables the transports you want
   active:

   ```json
   {
       "transports": {
           "shm":    {"enable": true},
           "nvlink": {"enable": true}
       }
   }
   ```

   Leave `--xport_type` empty so tebench does not override the config's
   enable list. `MC_TENT_CONF` is read by the engine's `ConfigHelper` and
   applies to both target and initiator.

2. **Register a mixed DRAM+VRAM segment via `--seg_type_mix`**:

   ```bash
   # Target: mixed DRAM+VRAM segment, all GPUs
   MC_TENT_CONF=/path/to/config.json ./tebench --backend=tent \
     --metadata_type=p2p --seg_name=tgtmix --seg_type_mix=dram,vram \
     --local_gpu_id=-1 &

   # Initiator: mixed DRAM+VRAM, 8 threads (4 DRAM→SHM, 4 VRAM→NVLink)
   MC_TENT_CONF=/path/to/config.json ./tebench --backend=tent \
     --metadata_type=p2p --target_seg_name=<SEG> --seg_type_mix=dram,vram \
     --local_gpu_id=-1 --op_type=write --duration=30 \
     --start_num_threads=8 --max_num_threads=8
   ```

   Initiator threads round-robin across the listed seg_types by
   `thread_id / target_count` (with one target: even→DRAM, odd→VRAM), and use
   the same seg_type on the local and the target side. The engine selects transport based on the target
   buffer's location — SHM for `cpu:N` buffers, NVLink for `cuda:N` buffers —
   so `/metrics` will show both `transport="shm"` and `transport="nvlink"`
   labels with non-zero counts from a single metrics endpoint.

3. **`--local_gpu_id=-1`** is recommended for VRAM so each worker thread
   gets its own GPU buffer. With the default `--local_gpu_id=0`, all VRAM
   threads share one GPU buffer and contend, which underrepresents NVLink
   throughput.

Use `--start_num_threads` ≥ 2 to exercise both memory types. When
`--seg_type_mix` is empty, tebench uses `--seg_type` for all buffers.

### 5.9 NIXL Backend

`--backend=nixl` creates a NIXL agent with the UCX plugin and registers one
page-aligned DRAM buffer of `--total_buffer_size` bytes on each side. The
target listens on `--seg_name` (default `0.0.0.0`) and `--rpc_server_port`
(default `0`, any free port) and prints the `<host>:<port>` to pass as
`--target_seg_name`; set `--seg_name` to an address the initiator can reach
when the two sides run on different hosts. The initiator fetches the target's
NIXL metadata and buffer address over that TCP connection before the first
case, so connection setup is not timed.

Each transfer runs the full NIXL request lifecycle inside the timer, the same
span the classic and TENT backends time from building their requests to
releasing their batch:

| Step | NIXL call |
| ---- | --------- |
| Create | build the local and remote descriptor lists, `createXferReq` |
| Submit | `postXferReq` |
| Wait | poll `getXferStatus` until it reports success |
| Release | `releaseXferReq` |

Each descriptor uses the same block offsets as the other backends, so
`--addr_layout` (Section 5.4) applies unchanged. Notifications are not used;
completion is detected by polling, as with the default `--notifi=false`. With `--split_output_jsonl`, `submit_us` is the time
in `postXferReq` and `wait_us` the polling time after it.

`--nixl_reuse_xfer=true` (default `false`) is a comparison mode: each worker
creates its request once per address and operation and reposts it, so `Avg Tx`
covers only submit and wait. It requires `--target_access=fixed`.

The NIXL backend supports `--seg_type=DRAM` with a single target and
`--metadata_type=p2p`, and rejects `--notifi` and `--xport_type`. UCX selects
the transport; set it with UCX environment variables, for example:

```bash
export NIXL_PLUGIN_DIR="$NIXL_PREFIX/lib/plugins"
export UCX_NET_DEVICES=mlx5_0:1 UCX_TLS=rc_mlx5,ud_mlx5

# Target
./tebench --backend=nixl --seg_type=DRAM --rpc_server_port=17777

# Initiator
./tebench --backend=nixl --seg_type=DRAM \
  --target_seg_name=127.0.0.1:17777 --op_type=read
```

`UCX_LOG_LEVEL=info` prints the transport UCX picked, which is worth checking
before comparing numbers: some UCX versions fall back to a software protocol
for NIXL READ unless `UCX_PROTO_ENABLE=n` is set.
