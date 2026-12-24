# TENT: Transfer Engine NEXT

TENT (Transfer Engine NEXT) is a runtime for point-to-point data movement in heterogeneous AI clusters.
It is the successor to the classic Mooncake Transfer Engine (TE) and is designed to better handle heterogeneous interconnects, dynamic topology, and partial failures.

TENT focuses on one goal: **move data efficiently and reliably without requiring applications to manage transport-specific details**.

## Background

In early deployments, Mooncake TE assumed that a process would bind to a single transport backend (for example, RDMA or NVLink) and use it for all transfers. This model works well in homogeneous environments, but it becomes limiting in modern clusters.

In practice, clusters often combine multiple interconnects. Even within a single job, some peers may be connected by NVLink, others by RDMA, and some only through host memory. Link quality can also change over time due to congestion, hardware resets, or transient failures.

Under these conditions, static backend selection and static multi-rail striping lead to two problems:

1. Transfers cannot adapt to changing connectivity.
2. Slow or degraded links dominate tail latency and reduce effective bandwidth.

TENT was introduced to address these issues by moving more decisions into the runtime.

## Core Design

TENT is based on three design choices.

### Dynamic Transport Selection

Applications using TENT do not select a transport backend directly. Instead, they submit transfer requests that describe **what data to move**, not **how to move it**.

For each request, the TENT runtime determines which transport backends and paths are available between the source and destination. It selects an execution plan at runtime and can change this decision for later requests if conditions change.

If a direct path is not available, TENT automatically constructs a staged transfer, such as moving data through host memory. This logic is handled entirely inside the runtime and does not require application changes.

### Fine-Grained Scheduling with Telemetry

When multiple paths or rails are available, TENT does not rely on static striping. Large transfers are divided into smaller slices, and each slice is scheduled independently.

The runtime uses simple telemetry, such as observed completion time and queue depth, to decide where to send each slice. Slower or congested paths naturally receive fewer slices, while faster paths receive more.

This approach allows TENT to use multiple rails efficiently while avoiding head-of-line blocking caused by a single slow path.

### In-Runtime Failure Handling

Partial failures are common in large clusters. Instead of surfacing these failures to applications, TENT handles them inside the data path.

If a path becomes slow or unavailable, the runtime temporarily stops scheduling slices on that path and continues using other available paths. If an entire backend becomes unavailable, another backend is selected automatically.

Slices are retried when necessary, and recovered paths are added back once they become stable. From the application's perspective, transfers continue to work, possibly with reduced performance for a short period.

## Architecture Overview

At a high level, TENT consists of:

* A declarative API for submitting transfer requests
* A segment abstraction that represents data locations
* A set of pluggable transport backends (RDMA, NVLink, shared memory, etc.)
* A runtime that performs path selection, scheduling, and failure handling
* A low-overhead datapath implemented with worker threads and lock-free queues

Transport backends are intentionally small and focused on data movement. Scheduling and policy decisions are centralized in the runtime.

## Typical Use Cases

TENT is intended for cases where data transfer is on the critical path, such as:

* KVCache movement in large language model inference
* Data exchange between pipeline stages
* Frequent model or parameter updates
* Transfers across mixed accelerator and memory configurations

## Summary

TENT extends the classic Mooncake Transfer Engine by moving transport selection, scheduling, and failure handling into the runtime. This allows applications to run efficiently on heterogeneous and changing hardware without embedding transport-specific logic.

The design favors predictable behavior and operational simplicity over manual tuning and static configuration.

## TENT C++ API Reference

[TENT C++ API Reference](../../api-reference/cpp/tent.md)

## TENT Metrics System

:::{toctree}
:maxdepth: 1

Metrics <metrics>
:::

## TENT Transport Selection

:::{toctree}
:maxdepth: 1

Transport Selection <transport-selector>
:::

## TENT High-Performance TCP

:::{toctree}
:maxdepth: 1

High-Performance TCP <hp-tcp>
:::

## TENT BareX

Install the BareX SDK headers and `libaccl_barex`. Use the same C++ ABI
for the SDK and Mooncake. Build with `-DUSE_TENT=ON -DUSE_BAREX=ON`.
BareX is disabled by default. Replace the example address and device name
with local values on each host.
Choose distinct ports for BareX and TENT RPC.

```json
{
  "metadata_type": "p2p",
  "metadata_servers": "P2PHANDSHAKE",
  "rpc_server_hostname": "192.0.2.10",
  "rpc_server_port": 5001,
  "transports": {
    "barex": {
      "enable": true,
      "ip": "192.0.2.10",
      "nic": "example0",
      "port": 5000
    }
  }
}
```

For multiple endpoints, replace `nic` and `port` with an `endpoints` array.
Each entry requires a unique `nic`, a unique `port` and a nonempty `gpus`
list of visible CUDA device ordinals. Assign each ordinal to at most one
endpoint. Registration fails for unlisted devices. Host memory uses the
first endpoint. Each host can choose its own mapping. Configure the SDK
to expose all listed devices before initializing the engine.

Register both buffers with `MemoryOptions::type = BAREX` and
`kGlobalReadWrite`. Set `Request::transport_hint = BAREX` to select BareX
for a request.

If the caller enables BareX or turns it off when `MC_TENT_CONF` enables it,
TENT honors the caller's explicit transport switches and reads endpoint
settings from the file. Otherwise the file retains its usual precedence.
Forced transports such as `MC_FORCE_TCP` still override the caller.

For a remote device that needs host staging, the peer advertises BareX
support on its memory segment. Only the registered host stage supplies the
remote key for the network transfer.

**Enabling BareX changes automatic memory allocation.** This affects callers
of `allocateLocalMemory` that leave the transport unspecified. The two
overloads differ for host memory.

- With a device location, TENT considers BareX before RDMA, UB, Fabric,
  TCP and HP-TCP. With a CPU or wildcard location, the location overload
  still prefers SHM over BareX when SHM is available.
- With `MemoryOptions::type = UNSPEC`, TENT considers BareX before those
  network transports and before SHM, including for host memory.

Existing MNNVL and global-address selection rules still apply. To keep
using a particular allocator, pass `MemoryOptions` with `type = RDMA`
or `type = SHM` where supported. Disable BareX to retain the previous
automatic order. For a generic platform allocation, an unspecified type
remains `UNSPEC` for subsequent registration. Use `Request::transport_hint`
to select a transport for a transfer.

Use the same BareX implementation on both hosts. Buffers up to 64 MiB use
one memory region. Larger buffers advertise a versioned list of keys for
64 MiB regions and a possible shorter final region. A nonempty READ or
WRITE must fit within both registrations. TENT splits a request at both
sets of region boundaries and posts the pieces in one SDK batch. For GPU
memory, use regular device allocations such as `cudaMalloc`. BareX rejects
CUDA virtual memory management (VMM) allocations.

For a single request within one local and one remote region, TENT uses
`WriteSingle` or `ReadSingle` with a view of the registered memory.
BareX can submit consecutive requests in one SDK call, even with
`merge_requests` disabled. They must use the same operation, local and
remote registrations, priority and deadline. Destination ranges must be
ordered and disjoint. Each request retains its own byte count.

When exactly two GPUs share a configured endpoint, a compatible GPU batch
of at least 512 KiB can use both channels in parallel. The batch must fit
in one group of up to 64 requests, with an even number of equal-sized
requests and one SDK entry per request. When benchmarking contiguous
requests, set `merge_requests` to `false` to keep them separate.
TENT resolves both channels before posting and places half the requests
on each. The two halves complete
independently. A failed completion makes every accepted WRITE in that SDK
call uncertain, so TENT suppresses automatic replay for those requests.

For latency-sensitive deployments with dedicated CPU capacity, SDKs that
support `ACCL_EVENT_POLL_MODE=busy` can poll the work and completion queues
continuously. Set this environment variable before SDK initialization.
This consumes CPU even when idle. TENT leaves the SDK setting unchanged.
Application polling is independent of the SDK mode. `waitTransfer` backs
off when a batch remains pending. A dedicated application thread can poll
`getTransferStatus` with a deadline when that backoff is undesirable.

Drain outstanding work on both hosts before unregistering memory. If
registration rollback or deregistration fails, keep the allocation alive
and retry unregistration with the original base and size. TENT withholds
failed keys and blocks reuse until cleanup succeeds. This also applies
when another transport released its keys while BareX was still busy.
A failed WRITE may have reached the peer, including earlier chunks of a
staged transfer. Check the remote state before retrying at the application
level.

For a two-host smoke test, enable `-DBUILD_UNIT_TESTS=ON` and build the
`tent_barex_smoke` target explicitly. It selects only BareX, writes 4096
bytes in eight requests of different sizes, clears the local buffer and
reads the data back. Both peers verify
the contents. The default test uses CPU memory. To test device memory,
build with `-DUSE_CUDA=ON` and pass `cuda:0` on both hosts. The platform
must support device memory registration.

Start the server with a fresh completion file path, then pass its `READY`
address to the client. After the client exits successfully, create the
completion file on the server within 90 seconds of `READY` to trigger
verification.

```text
tent_barex_smoke server LOCAL_IP NIC BAREX_PORT RPC_PORT DONE_PATH [cuda:0]
tent_barex_smoke client LOCAL_IP NIC BAREX_PORT RPC_PORT SERVER_IP:RPC_PORT [cuda:0]
```

## TENT Quality of Service

:::{toctree}
:maxdepth: 1

Quality of Service <qos>
:::

## TENT Slice Spraying

:::{toctree}
:maxdepth: 1

Slice Spraying <slice-spraying>
:::

## TENT Deadline Scheduling

:::{toctree}
:maxdepth: 1

Deadline Scheduling <deadline-scheduling>
:::

## TENT Failover

:::{toctree}
:maxdepth: 1

Failover <failover>
:::

## TENT Testing

:::{toctree}
:maxdepth: 1

Testing <testing>
:::
