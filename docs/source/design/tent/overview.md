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

TENT is based on four design choices.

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

### Centralized Startup Configuration

As TENT gains more configuration options, it becomes harder to tell whether each worker is running with the settings the application requested. Environment overrides and runtime constraints can change those settings without preventing startup. For example, an engine can start even if a requested optional transport fails to install.

TENT tracks where settings come from and what each engine actually applies. Callers such as vLLM and SGLang can use the [startup report](configuration.md) to verify a deployment, compare workers, and trace unexpected behavior to a specific override or initialization decision.

## Architecture Overview

At a high level, TENT consists of:

* A declarative API for submitting transfer requests
* A per-engine configuration resolver and startup report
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

## TENT Configuration

:::{toctree}
:maxdepth: 1

Configuration and Startup Reports <configuration>
:::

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

BareX is disabled by default. Install the BareX SDK headers and `libaccl_barex` with the same C++ ABI as Mooncake.
Build with `-DUSE_TENT=ON -DUSE_BAREX=ON` and use matching BareX implementations on both peers.
Save a JSON file on each host using its local IPv4 address, device name and distinct RPC and BareX ports.

```json
{
  "metadata_type": "p2p", "metadata_servers": "P2PHANDSHAKE",
  "rpc_server_hostname": "192.0.2.10", "rpc_server_port": 5001,
  "transports": {
    "barex": {"enable": true, "ip": "192.0.2.10", "nic": "example0", "port": 5000}
  }
}
```

For multiple endpoints, replace `nic` and `port` with an `endpoints` array of entries such as
`{"nic":"example0","port":5000,"gpus":[0,1]}`. Each needs a unique device, a unique port and a nonempty list
of visible CUDA ordinals. Assign each GPU at most once. Unlisted GPUs cannot register. Host memory uses the first endpoint.

If the caller enables BareX or disables it when `MC_TENT_CONF` enables it, the caller's explicit transport switches
take precedence over the file, which still supplies endpoint settings. Otherwise the file keeps its usual precedence.
Forced transports such as `MC_FORCE_TCP` take priority in either case.

**Enabling BareX changes automatic allocation** for `allocateLocalMemory` callers that leave the transport unspecified.
Both overloads prefer BareX over RDMA, UB, Fabric, TCP and HP-TCP. For host memory, the CPU or wildcard location
overload prefers SHM, while `MemoryOptions::type = UNSPEC` prefers BareX over SHM. MNNVL and global address rules
still apply. Specify `RDMA` or `SHM` explicitly where supported, or disable BareX to restore the previous order.

Generic platform allocations preserve `UNSPEC` for registration. For direct transfers, **register both buffers**
with `MemoryOptions::type = BAREX` and `kGlobalReadWrite`, then set `Request::transport_hint = BAREX`.
Use `cudaMalloc` for GPU memory. BareX rejects CUDA VMM allocations. For staged transfers, the peer advertises
BareX support on its segment and the registered host buffer supplies the remote key.

BareX registers regions of up to **64 MiB** and splits requests at local and remote region boundaries.
A single span uses `ReadSingle` or `WriteSingle`. Even with `merge_requests=false`, BareX can batch up to 64
consecutive requests with the same operation, registrations, priority and deadline. Destinations must be ordered
and disjoint. Each request retains its byte count. When exactly two GPUs share an endpoint, a batch of at least
512 KiB can use both channels if it contains an even number of equal-sized requests with one span each.

For **busy polling** on supported SDKs, set `ACCL_EVENT_POLL_MODE=busy` before initialization. This uses CPU even
when idle. TENT leaves the SDK setting unchanged. Application polling is independent. While `waitTransfer` backs
off for pending work, applications can poll `getTransferStatus` directly with a deadline.

**Drain both peers before unregistering.** If rollback or deregistration fails, keep the allocation alive and retry
unregistration with the original base and size. BareX withdraws unusable keys and retries only outstanding regions.
TENT blocks overlapping registrations and frees after partial cleanup. A busy response alone preserves an intact
registration. TENT suppresses replay when a WRITE outcome is uncertain. Check the peer before retrying a failed
WRITE, including a staged transfer whose earlier chunks may already have arrived.

For a **two-host smoke test**, enable `-DBUILD_UNIT_TESTS=ON` and build `tent_barex_smoke` explicitly.
Use each host's local JSON file. For GPU memory, build with `-DUSE_CUDA=ON` and append `cuda:0` on both hosts.

```text
tent_barex_smoke server CONFIG_PATH DONE_PATH [cuda:0]
tent_barex_smoke client CONFIG_PATH SERVER_IP:RPC_PORT [cuda:0]
```

Start the server with an unused `DONE_PATH` and pass its `READY` address to the client. The client writes 4096 bytes
in eight requests, clears its buffer and verifies the readback. After the client succeeds, create `DONE_PATH`
on the server within 90 seconds of `READY` to trigger server verification.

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
