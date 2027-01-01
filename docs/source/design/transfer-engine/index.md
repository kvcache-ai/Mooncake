# Transfer Engine

:::{toctree}
:maxdepth: 1
:hidden:

TENT <../tent/overview>
:::

## Overview
Mooncake Transfer Engine is a high-performance, zero-copy data transfer library designed around two core abstractions: Segment and BatchTransfer.

- [**Segment**](#segment) represents a contiguous address space that can be remotely read and written, which can be either non-persistent storage provided by DRAM or VRAM, known as **RAM Segment**, or persistent storage provided by NVMeof, known as **NVMeof Segment**.

- [**BatchTransfer**](#batchtransfer) encapsulates operation requests, specifically responsible for synchronizing data between a set of non-contiguous data spaces in one Segment and the corresponding spaces in another set of Segments, supporting Read/Write in both directions, thus acting like an asynchronous and more flexible AllScatter/AllGather.

![transfer_engine](../../image/transfer-engine.png)

As shown in the diagram, each specific client corresponds to a `TransferEngine`, which not only includes a RAM Segment but also integrates management for high-speed transfers across multiple threads and network cards. The RAM Segment, in principle, corresponds to the entire virtual address space of this `TransferEngine`, but in reality, only parts of it (known as a `Buffer`) are registered for (GPUDirect) RDMA Read/Write. Each Buffer can have separate permissions (corresponding to RDMA `rkey`, etc.) and network card affinity (e.g., preferred NICs for different types of memory).

Mooncake Transfer Engine provides interfaces through the `TransferEngine` class (located in `mooncake-transfer-engine/include/transfer_engine.h`), where the specific data transfer functions for different backends are implemented by the `Transport` class, currently supporting `TcpTransport`, `RdmaTransport`, `EfaTransport`, `NVMeoFTransport`, `NvlinkTransport`, `IntraNodeNvlinkTransport`, `HipTransport`, and `ShmTransport`.

(segment)=
### Segment
Segment represents a collection of source address ranges and target address ranges available during the data transfer process in Transfer Engine. That is, all local and remote addresses involved in `BatchTransfer` requests must be within the valid segment range. Transfer Engine supports the following two types of Segments.

#### 1. RAM Segment in Memory Address Space (DRAM, VRAM)
When each process starts, Transfer Engine automatically creates a segment named after its own `local_hostname` (see the initialization function of `TransferEngine`, which needs to be globally unique), which logically covers the entire memory address space, including storage media such as DRAM/VRAM. When using the `BatchTransfer` interface for transfer tasks, Transfer Engine automatically determines the corresponding hardware information to choose the best transfer method. **Each process has and only has one segment.** Other processes can reference the segment and complete read/write operations by calling the `openSegment` interface and passing the correct name.

In actual deployment, application systems usually only use part of the memory address space for data transfer, so Transfer Engine further divides the segment into multiple buffers internally. Each Buffer represents a contiguous address space located on the same device, and when users use the `BatchTransfer` interface to complete read/write operations, if referencing a RAM Segment, each read/write task must be within one of the valid buffers.

The memory range within a segment does not need to be contiguous, which means that multiple DRAM/VRAM address spaces can be allocated and included in the same segment.

In addition, Transfer Engine also supports registering some **local DRAM areas**, which are merely used as the local side storage space for data operations, such as the DRAM PageCache area of vLLM. It is also considered a part of the effective RAM Segment in the current process but cannot be referenced by other processes by calling the `openSegment` interface.

#### 2. NVMeof Segment
Transfer Engine also leverages the NVMeof protocol to support direct data transfer from files on NVMe to DRAM/VRAM via PCIe, without going through the CPU and achieving zero-copy. Users need to follow the instructions to mount remote storage nodes locally and use the `openSegment` interface for reference to complete data read/write operations.

For direct `NVMeoFTransport::submitTransfer` calls, each request must have a
nonzero length and fit entirely within the concatenated NVMe-oF buffers. Requests
may span adjacent buffers. A missing or incompatible segment, an overflowing
segment length, or an invalid request range returns `InvalidArgument` before any
request in that call is prepared or submitted; existing batch tasks are unchanged.
This validation does not make subsequent I/O execution atomic.

(batchtransfer)=
### BatchTransfer

With the help of Transfer Engine, Mooncake Store can achieve local DRAM/VRAM reading and writing of specified parts in valid segments  through TCP, (GPUDirect) RDMA, NVMe-of protocols, etc.

| Remote ↓ Local → | DRAM | VRAM |
| ---------------- | ---- | ---- |
| DRAM             | ✓    | ✓    |
| VRAM             | ✓    | ✓    |
| NVMe-of          | ✓    | ✓    |

- Local memcpy: If the target Segment is actually in the local DRAM/VRAM, direct data copy interfaces such as memcpy, cudaMemcpy are used.
- SHM: Same-host DRAM transfers of POSIX shm-backed buffers (`MC_FORCE_SHM=1`). With `-DENABLE_MULTI_PROTOCOL=ON` this installs SHM alongside RDMA/TCP; without it, SHM is the only transport. Objects are `0600` (same UID). Same hostname does not imply a shared `/dev/shm`. In-flight copies pin the cached mmap so prune/cap cannot unmap it.
- TCP: Supports data transfer between local DRAM and remote DRAM.
- RDMA: Supports data transfer between local DRAM/VRAM and remote DRAM/VRAM. It supports multi-network card pooling and retry functions in implementation.
- HIP: Supports intra-node data transfers between GPU VRAM and GPU VRAM, as well as between GPU VRAM and CPU DRAM, using IPC handles or Shareable handles for ROCm.
- cuFile (GPUDirect Storage): Implements data transfer between local DRAM/VRAM and Local/Remote NVMeof.

The BatchTransfer API uses an array of requests, which specify the operation type (READ or WRITE), data length, and local and remote memory addresses. The transfer operation is applicable to DRAM and GPU VRAM. The completion of these operations can be asynchronously monitored through the `getTransferStatus` API.

### Topology Aware Path Selection
Modern inference servers often consist of multiple CPU sockets, DRAM, GPUs, and RDMA NIC devices. Although it's technically possible to transfer data from local DRAM or VRAM to a remote location using any RDMA NIC, these transfers can be limited by the bandwidth constraints of the Ultra Path Interconnect (UPI) or PCIe Switch. To overcome these limitations, Transfer Engine implements a topology-aware path selection algorithm.

Before processing requests, each server generates a topology matrix and broadcasts it across the cluster.
This matrix categorizes network interface cards (NICs) into preferred and secondary lists for various types of memory, which types are specified during memory registration.
Under normal conditions, a NIC from the preferred list is selected for transfers, facilitating RDMA operations within the local NUMA or GPU Direct RDMA through the local PCIe switch only.
In case of failures, NICs from both lists may be utilized.
The process involves identifying the appropriate local and target NICs based on the memory addresses, establishing a connection, and executing the data transfer.

![topology-matrix](../../image/topology-matrix.png)

For instance, as illustrated in figure above, to transfer data from buffer 0 (assigned to cpu:0) in the local node to buffer 1 (assigned to cpu:1) in the target node, the engine first identifies the preferred NICs for cpu:0 using the local server's topology matrix and selects one, such as mlx5_1, as the local NIC. Similarly, the target NIC, such as mlx5_3, is selected based on the target memory address. This setup enables establishing an RDMA connection from mlx5_1@local to mlx5_3@target to carry out RDMA read and write operations.

To further maximize bandwidth utilization, a single request's transfer is internally divided into multiple slices when it exceeds the slice size plus the default fragment-merging threshold (default `MC_SLICE_SIZE` = 64 KiB and `MC_FRAGMENT_RATIO` = 4, so trailing fragments up to 16 KiB are merged and requests up to 80 KiB remain a single slice).
Each slice might use a different path, enabling collaborative work among all RDMA NICs.

### Endpoint Management
Mooncake Store employs a pair of endpoints to represent the connection between a local RDMA
NIC and a remote RDMA NIC. In practice, each endpoint
includes one or more RDMA queue pair objects. Connections in Mooncake Store are established in an on demand manner;
endpoints remain unpaired until the first request is made.
To prevent a large number of endpoints from slowing down
request processing, Mooncake Store employs endpoint pooling,
which caps the maximum number of active connections. We
use the SIEVE algorithm to manage endpoint eviction.
If a connection fails due to link errors, it is removed from the
endpoint pools on both sides and re-established during the
next data transfer attempt.

Evicted and deleted endpoints are moved to an internal `waiting_list_` and reclaimed asynchronously once their outstanding slices drain. Reclaim runs on every new endpoint insertion, and additionally on a ~1 Hz heartbeat from the per-context `monitorWorker`, so the waiting list drains even under failure load where new insertions stall while evictions continue.

### Fault Handling
In a multi-NIC environment, one common failure scenario is the temporary unavailability of a specific NIC, while other routes may still connect two nodes.
Mooncake Store is designed to adeptly manage such temporary
failures effectively. If a connection is identified as unavailable,
Mooncake Store automatically identifies an alternative, reachable
path and resubmits the request to a different RDMA NIC
device. Furthermore, Mooncake Store is capable of detecting problems with other RDMA resources, including RDMA contexts
and completion queues. It temporarily avoids using these
resources until the issue, such as a downed link, is resolved.

## Example: Transfer Engine Bench
The sample program provided in `mooncake-transfer-engine/example/transfer_engine_bench.cpp` demonstrates the basic usage of Transfer Engine by repeatedly reading/writing data blocks from the DRAM of the target node to the initiator node through the Transfer Engine interface. It can also be used to measure read and write throughput. Currently, the Transfer Engine Bench tool supports `rdma`, `barex`, `tcp`, `efa`, `nvlink`, `musa`, `nvlink_intra`, `hip`, `hylink`, `sunrise_link`, `ub`, `ubshmem`, and `flagcx` protocols.

After successfully compiling Transfer Engine, the test program `transfer_engine_bench` can be found in the `build/mooncake-transfer-engine/example` directory.

1. **Start the `metadata` service.** This service is used for the centralized highly available management of various metadata for Mooncake, including the internal connection status of Transfer Engine. It is necessary to ensure that both the initiator and target nodes can smoothly access this metadata service, so pay attention to:
   - The listening IP of the metadata service should not be 127.0.0.1; it should be determined in conjunction with the network environment. In the experimental environment, 0.0.0.0 can be used.
   - On some platforms, if the initiator and target nodes have set the `http_proxy` or `https_proxy` environment variables, it will also affect the communication between Transfer Engine and the metadata service.

   Transfer Engine support multiple kinds of metadata services, including `etcd`, `redis`, and `http`. The following describes how to start the metadata service using `etcd` and `http` as examples.

   1.1. **`etcd`**

   By default, the use of etcd service is off. To use etcd service in transfer engine, in `mooncake-common/common.cmake`, change the switch of `USE_ETCD` from `OFF` to `ON`.
   For example, the following command line can be used to start the etcd service:
      ```bash
      etcd --listen-client-urls http://0.0.0.0:2379  --advertise-client-urls http://10.0.0.1:2379
      ```

   1.2. **`http`**

   For example, you can use the `http` service in the `mooncake-transfer-engine/example/http-metadata-server` example:
      ```bash
      # cd mooncake-transfer-engine/example/http-metadata-server
      go run . --addr=:8080
      ```

2. **Start the target node.**
    ```bash
    ./transfer_engine_bench --mode=target \
                            --metadata_server=etcd://10.0.0.1:2379 \
                            [--local_server_name=TARGET_NAME] \
                            [--device_name=erdma_0 | --auto_discovery]
    ```
   The meanings of the various parameters are as follows:
   - `--mode=target` indicates the start of the target node. The target node does not initiate read/write requests; it passively supplies or writes data as required by the initiator node.
      > [!NOTE]
      > In actual applications, there is no need to distinguish between target nodes and initiator nodes; each node can freely initiate read/write requests to other nodes in the cluster.
   - `--metadata_server` is the address of the metadata server. Its form is `[proto]://[hostname:port]`. For example, the following addresses are VALID:
      - Use `etcd` as metadata storage: `"10.0.0.1:2379"`, `"etcd://10.0.0.1:2379"` or `"etcd://10.0.0.1:2379,10.0.0.2:2379"`
      - Use `redis` as metadata storage: `"redis://10.0.0.1:6379"`
      - Use `http` as metadata storage: `"http://10.0.0.1:8080/metadata"`
   - `--local_server_name` represents the segment name of current node, which does not need to be set in most cases. If this option is not set, the value is equivalent to the hostname of this machine (i.e., `hostname(2)`). This should keep unique among the cluster.
   - `--device_name` indicates the name of the RDMA network card used in the transfer process (separated by commas without space). You can also specify `--auto_discovery` to enable discovery topology automatically, which generates a network card priority matrix based on the operating system configuration.
   - In network environments that only support TCP, the `--protocol=tcp` parameter can be used; in this case, there is no need to specify the `--device_name` parameter.

1. **Start the initiator node.**
    ```bash
    ./transfer_engine_bench --metadata_server=etcd://10.0.0.1:2379 \
                            --segment_id=TARGET_NAME \
                            [--local_server_name=INITIATOR_NAME] \
                            [--device_name=erdma_1 | --auto_discovery]
    ```
   The meanings of the various parameters are as follows (the rest are the same as before):
   - `--segment_id` is the segment name of target node. It needs to be consistent with the value passed to `--local_server_name` when starting the target node (if any).

   Under normal circumstances, the initiator node will start the transfer operation, wait for 10 seconds, and then display the "Test completed" message, indicating that the test is complete.

   The initiator node can also configure the following test parameters: `--operation` (can be `"read"` or `"write"`), `batch_size`, `block_size`, `duration`, `threads`, etc.

> [!NOTE]
> If an exception occurs during execution, it is usually due to incorrect parameter settings. It is recommended to refer to the [troubleshooting document](../../troubleshooting/troubleshooting.md) for preliminary troubleshooting.

### Sample Run

The following video shows a normal run as described above, with the Target on the right and the Initiator on the left, at the end of the test the Initiator reports the test duration (10 seconds), IOPS (379008 requests/s), and throughput (19.87 GiB/s). The throughput here exceeds the maximum throughput supported by a single card on the host computer used.

![transfer-engine-running](../../image/transfer-engine-running.gif)

## Transfer Engine C/C++ API
Transfer Engine provides interfaces through the `TransferEngine` class (located in `mooncake-transfer-engine/include/transfer_engine.h`), where the specific data transfer functions for different backends are implemented by the `Transport` class, currently supporting `TcpTransport`, `RdmaTransport`, `EfaTransport` (for AWS EFA), `NVMeoFTransport`, `NvlinkTransport` (for NVIDIA GPUs), `IntraNodeNvlinkTransport` (for NVIDIA GPUs), `HipTransport` (for AMD GPUs), and `ShmTransport` (POSIX shm for same-host DRAM).

For a complete C++ API reference, see [Transfer Engine C++ API Reference](../../api-reference/cpp/transfer-engine.md).

### Data Transfer
Transfer Engine provides batch-based read/write transfers between segments (DRAM/VRAM/NVMeof). A typical flow is: register local memory, open a target segment, submit a batch, and poll status. Detailed function signatures and usage are documented in the C++ API reference.

### Multi-Transport Management

The `TransferEngine` class internally manages multiple backend `Transport` classes.
And it will discover the topology between CPU/CUDA and RDMA devices automatically
(more device types are working in progress, feedbacks are welcome when the automatic discovery mechanism is not accurate),
and it will install `Transport` automatically based on the topology.

### Segment Management and Metadata Format
Segment metadata is stored in the metadata service. The following format is provided for reference.

<details>
<summary><strong>Metadata Format</strong></summary>

```
// Used to find the communicable address and exposed rpc port based on server_name.
// Created: when calling TransferEngine::init().
// Deleted: when TransferEngine is destructed.
Key = mooncake/rpc_meta/[server_name]
Value = {
    'ip_or_host_name': 'node01'
    'rpc_port': 12345
}

// For segments, the key naming method of mooncake/[proto]/[segment_name] is used, and the segment name can use the Server Name.
// A segment corresponds to a machine, and a buffer corresponds to different segments of memory or different files or different disks on the machine. Different buffers of the same segment are in the same fault domain.

// RAM Segment, used by RDMA Transport to obtain transfer information.
// Created: command line tool register.py, at this time buffers are empty, only fill in the information that can be known in advance.
// Modified: TransferEngine at runtime through register / unregister to add or delete Buffer.
Key = mooncake/ram/[segment_name]
Value = {
    'name': server_name,
    'protocol': rdma,
    'devices': [
        { 'name': 'mlx5_2', 'lid': 17, 'gid': 'fe:00:...' },
        { 'name': 'mlx5_3', 'lid': 22, 'gid': 'fe:00:...' }
    ],
    'priority_matrix': {
        "cpu:0": [["mlx5_2"], ["mlx5_3"]],
        "cpu:1": [["mlx5_3"], ["mlx5_2"]],
        "cuda:0": [["mlx5_2"], ["mlx5_3"]],
    },
    'buffers': [
        {
            'name': 'cpu:0',
            'addr': 0x7fa16bdf5000,
            'length': 1073741824,
            'rkey': [1fe000, 1fdf00, ...], // Same length as 'devices' and 'lkey'
            'lkey': [1fe000, 1fdf00, ...], // Same length as 'devices' and 'rkey'
        },
    ],
}

// Created: command line tool register.py, determine the file path that can be mounted.
// Modified: command line tool mount.py, add a mapping of the machine mounting the file to the file path on the mounting machine to the buffers.local_path_map.
Key = mooncake/nvmeof/[segment_name]
Value = {
    'name': server_name,
    'protocol': nvmeof,
    'buffers':[
    {
        'length': 1073741824,
        'file_path': "/mnt/nvme0" // The file path on this machine
        'local_path_map': {
            "node01": "/mnt/transfer_engine/node01/nvme0", // The machine mounting the file -> The file path on the mounting machine
            .....
        },
     }，
     {
        'length': 1073741824,
        'file_path': "/mnt/nvme1",
        'local_path_map': {
            "node02": "/mnt/transfer_engine/node02/nvme1",
            .....
        },
     }
    ]
}
```
</details>

(http-metadata-server)=
### HTTP Metadata Server

The HTTP server should implement three following RESTful APIs, while the metadata server configured to `http://host:port/metadata` as an example:

1. `GET /metadata?key=$KEY`: Get the metadata corresponding to `$KEY`.
2. `PUT /metadata?key=$KEY`: Update the metadata corresponding to `$KEY` to the value of the request body.
3. `DELETE /metadata?key=$KEY`: Delete the metadata corresponding to `$KEY`.

For specific implementation, refer to the demo service implemented in Golang at [mooncake-transfer-engine/example/http-metadata-server](gh-dir:mooncake-transfer-engine/example/http-metadata-server).

## Using Transfer Engine in Your Projects

(using-python-interface)=
### Using Python Interface

For Python applications, use `mooncake.engine.TransferEngine` directly. Most
serving-framework users should configure Mooncake through vLLM or SGLang
instead; this example is for developers who need to call the low-level Transfer
Engine API.

Install Mooncake from PyPI before running this example. The package selected in
the [Quick Start installation step](../../getting_started/quick-start.md#installation)
also provides the Transfer Engine Python bindings and runtime components.

#### Runtime prerequisites

The Python scripts below only import the Python standard library and
`mooncake.engine`, but the Mooncake package still depends on the system runtime
libraries used by the transfer stack. On Ubuntu, install them with:

```bash
sudo apt-get update && sudo apt-get install -y libcurl4 libibverbs1 rdma-core librdmacm1 libnuma1 liburing2
```

The local TCP example uses `P2PHANDSHAKE`, so it does not require a separate
metadata service. When using RDMA, make sure RDMA drivers, devices, and device
permissions are configured; you may need to run with `sudo` or adjust device
permissions.

The following two-process TCP example keeps the Python-side dependencies minimal
by using only the Python standard library plus the Mooncake package.

::::{dropdown} Receiver (`receiver.py`)

Save the following as `receiver.py`, then run it in the first terminal:

```python
import ctypes
import json
import socket

from mooncake.engine import TransferEngine


HOSTNAME = "localhost"
METADATA_SERVER = "P2PHANDSHAKE"
PROTOCOL = "tcp"
DEVICE_NAME = ""
BUFFER_SIZE = 1024 * 1024


def main():
    engine = TransferEngine()
    engine.initialize(HOSTNAME, METADATA_SERVER, PROTOCOL, DEVICE_NAME)
    session_id = f"{HOSTNAME}:{engine.get_rpc_port()}"

    server_buffer = (ctypes.c_uint8 * BUFFER_SIZE)()
    server_ptr = ctypes.addressof(server_buffer)
    server_len = ctypes.sizeof(server_buffer)

    ret = engine.register_memory(server_ptr, server_len)
    if ret != 0:
        raise RuntimeError("Mooncake memory registration failed.")

    print(f"Receiver session ID: {session_id}")
    print(f"Receiver buffer address: {server_ptr}, length: {server_len}")

    listener = None
    try:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("0.0.0.0", 5555))
        listener.listen(1)

        print("Waiting for sender to connect on port 5555...")
        conn, _ = listener.accept()
        with conn:
            payload = {
                "session_id": session_id,
                "ptr": server_ptr,
                "len": server_len,
            }
            conn.sendall(json.dumps(payload).encode("utf-8") + b"\n")
            print("Buffer information sent to sender.")

        input("Press Enter after the sender finishes...")
        print(f"First byte in receiver buffer: {server_buffer[0]}")
    finally:
        ret = engine.unregister_memory(server_ptr)
        if ret != 0:
            raise RuntimeError("Mooncake memory deregistration failed.")
        if listener is not None:
            listener.close()


if __name__ == "__main__":
    main()
```

::::

::::{dropdown} Sender (`sender.py`)

Save the following as `sender.py`, then run it in a second terminal:

```python
import ctypes
import json
import socket

from mooncake.engine import TransferEngine


HOSTNAME = "localhost"
METADATA_SERVER = "P2PHANDSHAKE"
PROTOCOL = "tcp"
DEVICE_NAME = ""
BUFFER_SIZE = 1024 * 1024


def recv_json_line(sock):
    chunks = []
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            break
        chunks.append(chunk)
        if b"\n" in chunk:
            break
    return json.loads(b"".join(chunks).split(b"\n", 1)[0].decode("utf-8"))


def main():
    with socket.create_connection(("localhost", 5555)) as sock:
        buffer_info = recv_json_line(sock)

    server_session_id = buffer_info["session_id"]
    server_ptr = buffer_info["ptr"]
    server_len = buffer_info["len"]
    print(f"Receiver session ID: {server_session_id}")
    print(f"Receiver buffer address: {server_ptr}, length: {server_len}")

    engine = TransferEngine()
    engine.initialize(HOSTNAME, METADATA_SERVER, PROTOCOL, DEVICE_NAME)
    session_id = f"{HOSTNAME}:{engine.get_rpc_port()}"

    client_buffer = (ctypes.c_uint8 * BUFFER_SIZE)()
    client_ptr = ctypes.addressof(client_buffer)
    client_len = ctypes.sizeof(client_buffer)
    ctypes.memset(client_ptr, 1, client_len)

    ret = engine.register_memory(client_ptr, client_len)
    if ret != 0:
        raise RuntimeError("Mooncake memory registration failed.")

    try:
        print(f"Sender session ID: {session_id}")
        print("Transferring data to receiver...")
        ret = engine.transfer_sync_write(
            server_session_id,
            client_ptr,
            server_ptr,
            min(client_len, server_len),
        )
        if ret < 0:
            raise RuntimeError("Transfer failed.")
        print("Transfer successful.")
    finally:
        ret = engine.unregister_memory(client_ptr)
        if ret != 0:
            raise RuntimeError("Mooncake memory deregistration failed.")


if __name__ == "__main__":
    main()
```

::::

For more Python APIs, see [Transfer Engine Python API](../../api-reference/python/transfer-engine.md).

### Using C/C++ Interface
After compiling Mooncake Store, you can move the compiled static library file `libtransfer_engine.a` and the C header files `transfer_engine_c.h` and `task_congestion_status_c.h` (unconditionally included by `transfer_engine_c.h`) into your own project. There is no need to reference other files under `src/transfer_engine`.

### Using Golang Interface
To support the operational needs of P2P Store, Transfer Engine provides a Golang interface wrapper, see `mooncake-p2p-store/src/p2pstore/transfer_engine.go`.

When compiling the project, enable the `-DWITH_P2P_STORE=ON` option to compile the P2P Store example program at the same time.

### Using Rust Interface
`mooncake-transfer-engine/rust` ships `transfer_engine_rust`, a library crate
that wraps the Transfer Engine C API (`transfer_engine_c.h`). Hot-path types
(`TransferRequest`, `BufferEntry`, `TransferStatus`) match the C ABI so
`submit_transfer` is a zero-copy FFI call. A throughput benchmark example
(`examples/transfer_engine_bench.rs`) mirrors
[transfer_engine_bench.cpp](gh-file:mooncake-transfer-engine/example/transfer_engine_bench.cpp).

To build the library and example, install a Rust toolchain and libclang, then
configure CMake with `-DWITH_RUST_EXAMPLE=ON`. See the
[Transfer Engine Rust API](../../api-reference/rust/transfer-engine.md) for
signatures and the crate `README.md` for Cargo-only builds.

## Advanced Runtime Options
For advanced users, TransferEngine provides the following advanced runtime options, all of which can be passed in through **environment variables**.

- `MC_NUM_CQ_PER_CTX` The configured number of CQs per device instance defaults to `1`, but `RdmaContext::construct()` raises the actual count to at least `MC_WORKERS_PER_CTX` (default `2`) so each transfer worker has a dedicated CQ. The effective default is therefore `2`.
- `MC_NUM_COMP_CHANNELS_PER_CTX` The number of Completion Channel created per device instance, default value 1
- `MC_IB_PORT` The IB port number used per device instance, default value 1
- `MC_IB_TC` Adjust RDMA NIC Traffic Class when switch/NIC defaults differ or for traffic planning. Default value -1
- `MC_IB_SL` Set the InfiniBand Service Level (0-15) of RDMA QPs. The switch maps SL to a Virtual Lane for QoS isolation, e.g. to steer KV-cache traffic into a different VL than Expert-Parallel all-to-all traffic that shares the same NIC. -1 keeps the default (0). Default value -1
- `MC_IB_TIMEOUT` RC local ACK timeout exponent, an integer from 1 to 31. The timeout is `4.096 microseconds * 2^n`; default 14 (about 67 ms), and 18 is about 1.07 s. Zero (infinite timeout), out-of-range values, and malformed values are rejected with a warning. Longer timeouts delay recovery from packet loss or a stalled peer. This controls the ACK timeout of the RDMA transport's QPs, both the data QPs and each endpoint's notification QP. It does not change the transfer deadline, RNR timeout, retry count, the `rdma_twosided` control channel, or TENT transport (whose equivalent is `endpoint.send_timeout`).
- `MC_IB_PCI_RELAXED_ORDERING` Controls PCIe Relaxed Ordering (RO) for RDMA memory regions. `0`: disabled, `1`: enabled if supported by hardware (default), `2`: auto. Requires `ibv_reg_mr_iova2` (libibverbs ≥ 1.8); falls back to strict ordering if unavailable.
- `MC_MLX5_QP_UDP_SPORTS` Comma-separated list of UDP source ports (0-65535) used to override the RoCEv2 UDP source port of each QP, for spreading traffic across different ECMP/LAG paths. QP at index *i* uses `list[i % size]`. Default empty (driver chooses). **Requires** an mlx5 NIC + RoCEv2, and the binary built with `-DUSE_MLX5DV=ON`. Recommend ports in the dynamic range 49152-65535. Example: `MC_MLX5_QP_UDP_SPORTS="49152,49153,49154,49155"`
- `MC_MLX5_QP_LAG_PORT_BALANCE` Set to `1` or `true` to enable automatic LAG port balancing across bonded physical ports. QP at index *i* is pinned to port `(i % num_lag_ports) + 1`; the number of LAG ports is queried from hardware via `mlx5dv_query_device` at startup and printed in the device log. If the device is not in LAG mode the setting is a no-op. Default: disabled. **Requires** the binary built with `-DUSE_MLX5DV=ON`. Example: `MC_MLX5_QP_LAG_PORT_BALANCE=1`
- `MC_USE_RDMA_DC` Set to `1`, `true`, `yes`, or `on` (case-insensitive) to enable experimental RDMA Dynamically Connected (DC, mlx5dv DCI/DCT) mode for classic `RdmaTransport` one-sided `READ`/`WRITE`. Default: `false` (classic RC). **Requires** an mlx5 NIC supporting DC and a binary built with `-DUSE_MLX5DV=ON`; fails explicitly with `ERR_NOT_IMPLEMENTED` (no silent fallback to RC) when `-DUSE_MLX5DV=ON` was not compiled in or the device does not support mlx5dv DC. Each RNIC context automatically generates a random non-zero 64-bit DCT access key published in segment metadata. Both peers must enable `MC_USE_RDMA_DC` (mixed RC/DC peers are rejected explicitly). In DC mode, `MC_RDMA_SIGNAL_INTERVAL > 1` is ignored (every WR is signaled) and native RDMA notifications are disabled (falling back to OOB TCP when `MC_RDMA_NOTIFY_OOB_FALLBACK=1`, the default). Applies to classic `rdma` transport only (not `rdma_twosided` or TENT).
- `MC_RDMA_DC_NUM_DCI` Number of DCI QPs created per transfer worker thread on each RNIC when `MC_USE_RDMA_DC` is enabled. Valid range: `1` to `64`; default `4`. Invalid or out-of-range values are ignored with a warning. Total QPs per RNIC context is `1 + MC_WORKERS_PER_CTX * MC_RDMA_DC_NUM_DCI` (1 shared DCT plus per-worker DCIs), which stays constant per process regardless of peer count.
- `MC_RDMA_DC_DCI_SELECTION` Policy for selecting DCI QPs within a worker thread when `MC_USE_RDMA_DC` is enabled. Valid values: `peer_hash` (default, case-insensitive) or `round_robin`. `peer_hash` hashes the peer NIC path to a single preferred DCI to preserve per-peer affinity; `round_robin` stripes each posted batch across all available healthy DCIs and is recommended on dual-port bonded LAG devices (`mlx5_bond_*`) to utilize aggregate link bandwidth. Invalid values are ignored with a warning.
- `MC_GID_INDEX` The GID index used per device instance. Unset (the default): automatic selection — the engine ranks the device's GID table and picks the best candidate, preferring an entry with a network device. Set to `0` or higher to pin a specific GID index. When `MC_GID_INDEX` is unset, `NCCL_IB_GID_INDEX` is read as a fallback. On nodes where several pods share one RDMA device the GID table holds entries for the interfaces of all pods on the node, so pinning a fixed index (for example 3) can select another pod's interface — leave it unset to let the engine pick per instance
- `MC_PKEY_INDEX` The QP `pkey_index` (partition key table index) used when transitioning the QP to the INIT state. Valid range: 0 to 65535. Default value 0. Set this when the partition key required for your fabric is not at index 0 of the HCA's pkey table
- `MC_MAX_CQE_PER_CTX` The CQ buffer size per device instance, default value 4096
- `MC_MAX_EP_PER_CTX` The maximum number of active EndPoint per device instance, default value 65536. **Note:** For versions prior to 0.3.7.post1, the default value is 256, and it cannot be manually set to 65536. The maximum supported value is 65535!
- `MC_NUM_QP_PER_EP` The number of QPs per EndPoint, the more the number, the better the fine-grained I/O performance, default value 2
- `MC_MAX_SGE` The maximum number of SGEs supported per QP, default value 4 (or the highest value supported by the platform)
- `MC_MAX_WR` The maximum number of Work Request supported per QP, default value 256 (or the highest value supported by the platform). **On EFA this should be left unset:** the transport derives the depth from the libfabric provider's transmit queue (a per-device attribute, so no fixed value is right on every instance type), and an override that exceeds it is clamped. See the EFA transport page.
- `MC_MAX_RECV_WR` Receive queue depth of the classic RDMA transport's data RC QPs, 1-65535, clamped to the device's `max_qp_wr`. These QPs only carry one-sided READ/WRITE and never post a receive, so the receive queue is unused; when unset (the default) it equals `MC_MAX_WR` as before. Setting a small value (e.g. 16) reduces per-QP receive-queue memory on hosts with many endpoints. The native notification QP is not affected. Invalid values are ignored.
- `MC_MAX_RD_ATOMIC` Initiator RD-atomic depth (`max_rd_atomic`, set when the QP moves to RTS): how many RDMA READ/atomic operations a data RC QP may have outstanding. 1-255, clamped to the device's `max_qp_init_rd_atom`. When unset (the default) the transport uses the device limit capped at 16.
- `MC_MAX_DEST_RD_ATOMIC` Responder RD-atomic depth (`max_dest_rd_atomic`, set when the QP moves to RTR): how many incoming RDMA READ/atomic operations a data RC QP accepts. 1-255, clamped to the device's `max_qp_rd_atom`. When unset (the default) the transport uses the device limit capped at 16. Lower these on NICs that misbehave at a deeper READ depth; use the same value on both sides, because the responder depth must be at least the peer's initiator depth. The effective per-device values are logged at startup when either variable is set.
- `MC_RDMA_SIGNAL_INTERVAL` How often classic RDMA posts a signaled WR. Default 1 (every WR produces a CQE, the historical path). Values greater than 1 post unsignaled WRs and complete them from a per-QP FIFO when a signaled CQE arrives; the last WR of each `ibv_post_send` chain is always signaled so the SQ cannot fill with only unsignaled WRs. Unsignaled WRs occupy SQ slots until that CQE, so large intervals may need a larger `MC_MAX_WR`. Interval `>1` also requires that failed and flushed WRs still generate CQEs without `IBV_SEND_SIGNALED` (InfiniBand RC). Providers that omit those CQEs must keep the default of 1. Invalid values are ignored. This option applies to classic `RdmaTransport` only. Ignored when `MC_USE_RDMA_DC` is enabled (DC mode forces every WR signaled).
- `MC_MAX_INLINE` The maximum inline write data volume (bytes) supported per QP, default value `64`. Values above hardware capability are not automatically clamped and may cause `ibv_create_qp()` to fail.
- `MC_MTU` The MTU length used per device instance, can be 512, 1024, 2048, 4096, default value 4096 (or the maximum length supported by the platform)
- `MC_WORKERS_PER_CTX` The number of asynchronous worker threads corresponding to each device instance
- `MC_BATCH_SUBMIT_THREADS` Worker threads per engine for synchronous batch preparation and submission. The default of `0` starts no batch-submit workers. Set `1` for a single sub-batch or use `2` or `4` to split an eligible batch into independent sub-batches. Values must be integers in `0..32`. This is separate from classic posting workers and TENT lanes.
- `MC_BATCH_SUBMIT_MIN_SIZE` Minimum number of descriptors in an input batch required to use batch-submit worker threads, default `4096`, positive integer. Both settings are read when the engine is initialized. The pool admits at most 16 parent calls. Further callers wait within their existing transfer deadline.

- `MC_RDMA_WORKER_IDLE_SPIN_US` How long (in microseconds) an RDMA worker thread keeps busy-polling after its device instance becomes idle before it sleeps, default value 100000 (100 ms), range 0-10000000. Each polling worker occupies a whole CPU core, so a lower value saves CPU when transfers are intermittent, at the cost of a thread wake-up when the next transfer arrives. 0 sleeps as soon as the device instance is idle
- `MC_SLICE_SIZE` The segmentation granularity of user requests in Transfer Engine
- `MC_RETRY_CNT` The maximum number of retries in Transfer Engine
- `MC_TE_FILTERS` Restrict which RDMA NICs the engine discovers and uses, as a comma-separated allow-list of device names (e.g. `mlx5_bond_0,mlx5_bond_1`). Only the listed NICs are kept; all others are ignored. Unset (default) discovers all NICs. Honored by both Classic Transfer Engine and TENT (maps to `topology/rdma_whitelist`). Useful on multi-NIC / multi-NUMA hosts to keep the engine (and its rail selection) off NICs that are not routable to the peer.
- `MC_TE_FILTERS_EXCLUDE` (TENT only; ignored by Classic TE) The deny-list counterpart of `MC_TE_FILTERS`: a comma-separated list of device names to exclude from discovery. Ignored if `MC_TE_FILTERS` is set (allow-list takes precedence). Unset (default) excludes nothing.
- `MC_AUTO_GID_MAX_RETRIES` The maximum number of automatic local GID reprobe retries during classic RDMA handshake recovery. Default value 2. Set to 0 to disable automatic GID retry.
- `MC_LOG_LEVEL` This option can be set as `TRACE`/`INFO`/`WARNING`/`ERROR` (see [glog doc](https://github.com/google/glog/blob/master/docs/logging.md)), and more detailed logs will be output during runtime
- `MC_DISABLE_METACACHE` Disable local meta cache to prevent transfer failure due to dynamic memory registrations, which may downgrades the performance
- `MC_TE_METADATA_REFRESH_INTERVAL_SECONDS` Periodically refresh Transfer Engine metadata-derived local caches. Currently refreshes cached remote segment descriptors from the metadata service. Default value 0 disables background polling; callers may still manually invoke `syncSegmentCache()`. Set a positive interval in seconds when peers may re-register the same segment name after restart and cached descriptors must converge automatically
- `MC_HANDSHAKE_LISTEN_BACKLOG` The backlog size of socket listening for handshaking, default value is 128
- `MC_HANDSHAKE_CONNECT_TIMEOUT` Connect timeout in seconds for outbound handshake-port requests (QP handshake, probe, notify, metadata exchange), default value is 5. Bounds the stall when the peer address is unreachable; without it, a connect to an unroutable address (e.g. a removed node) blocks for the kernel's full TCP SYN retry cycle, which can take minutes
- `MC_HANDSHAKE_RECV_TIMEOUT` sets the receive timeout (`SO_RCVTIMEO`) for each blocking read on an outbound handshake socket. It accepts 1 to 3599 seconds and defaults to 60. Active RDMA handshakes run asynchronously on `ActiveEndpointSetupExecutor`, so a stalled read leaves the posting worker free to process cancellations and other peers. A reply may require multiple reads. This timeout does not bound the full RPC or the time needed to drain a batch.
- `MC_HANDSHAKE_MAX_LENGTH` The maximum handshake message length in bytes for P2P mode. Valid range: 1MB to 128MB. Default value is 1MB (1048576 bytes). Increase this value when using a single RDMA instance with many registered memory buffers (>10,000) to avoid handshake failures. Example: set to 10485760 for 10MB
- `MC_LOG_DIR` Specify the directory path for log redirection files. If invalid, log to stderr instead.
- `MC_REDIS_PASSWORD` The password for Redis storage plugin, only takes effect when Redis is specified as the metadata server. If not set, no authentication will be attempted to log in to the Redis.
- `MC_REDIS_DB_INDEX` The database index for Redis storage plugin, must be an integer between 0 and 255. Only takes effect when Redis is specified as the metadata server. If not set or invalid, the default value is 0.
- `MC_FRAGMENT_RATIO ` In RdmaTransport::submitTransferTask, if the last data piece after division is ≤ 1/MC_FRAGMENT_RATIO of the block size, it merges with the previous block to reduce overhead. The default value is 4

**RDMA NIC affinity options.** Three switches — `MC_ENABLE_HCA_PEER_AFFINITY`, `MC_RDMA_WRITE_PREFER_DEST_NIC`, and `MC_ENABLE_DEST_DEVICE_AFFINITY` — are mutually exclusive and resolved once at startup with priority `MC_ENABLE_HCA_PEER_AFFINITY` > `MC_RDMA_WRITE_PREFER_DEST_NIC` > `MC_ENABLE_DEST_DEVICE_AFFINITY`. A requested option that is overridden is logged as a warning, followed by an `rdma_affinity: ...` summary of the requested and effective options. `MC_ENABLE_HCA_PEER_AFFINITY`, `MC_NIC_PEER_AFFINITY`, and `MC_RDMA_WRITE_PREFER_DEST_NIC` apply to classic `RdmaTransport` only; under TENT they are ignored with a warning.

- `MC_RDMA_WRITE_PREFER_DEST_NIC` Classic RDMA only; default false. A WRITE into the peer's GPU memory starts from the HCA the peer's topology selects for that GPU: the sender takes the HCA of the same name, looking it up among the HCAs listed for the source buffer's location first and then among all of its HCAs. It implies `MC_ENABLE_DEST_DEVICE_AFFINITY`, so the peer answers on that same-named HCA, and the two hosts need matching HCA names for the same rail. Each receiver GPU is thus written through the HCAs its own topology prefers, at the cost that the sender may read the source GPU through an HCA that is not local to it. To write each GPU through exactly one HCA, the receiver's topology must list one preferred HCA per GPU; where auto-discovery ties several (for example VMs with a flat PCI tree), set `MC_CUSTOM_TOPO_JSON` on both hosts. Explicit per-request NIC hints take precedence; for READs, writes into host memory, senders without an HCA of that name, and retries, the sender picks its HCA as usual.
- `MC_ENABLE_DEST_DEVICE_AFFINITY` Enable device affinity for RDMA performance optimization. When enabled, Transfer Engine will prioritize communication with remote NICs that have the same name as local NICs to reduce QP count and improve network performance in rail-optimized topologies. The default value is false.
- `MC_ENABLE_HCA_PEER_AFFINITY` Enable peer NIC selection driven by the explicit `MC_NIC_PEER_AFFINITY` map; default false. Treated as inactive when `MC_NIC_PEER_AFFINITY` yields no valid mapping.
- `MC_NIC_PEER_AFFINITY` Semicolon-separated `local_hca=peer_hca[,peer_hca]` rules for `MC_ENABLE_HCA_PEER_AFFINITY`; ignored with a warning when that option is disabled.
- `MC_TRACK_RDMA_POSTED_SLICES` Enable RDMA posted-slice tracking for timeout diagnostics. When enabled, CQ timeout logs include stuck transfer groups by peer NIC path, slice count, bytes, oldest post age, and sample addresses. This adds synchronization on the RDMA post and poll hot paths, so it is disabled by default and should be enabled only while diagnosing stuck completions.
- `MC_ENABLE_PARALLEL_REG_MR` Control parallel memory region registration across multiple RDMA NICs. Valid values: -1 (auto, default), 0 (disabled), 1 (enabled). When set to -1, parallel registration is automatically enabled when multiple RNICs exist and memory has been pre-touched. Note: If memory hasn't been touched before registration, parallel registration can be slower than sequential registration
- `MC_MAX_CONCURRENT_REG_MR` Cap how many buffers the EFA and RDMA transports process concurrently in `registerLocalMemoryBatch` and `unregisterLocalMemoryBatch`. The default 0 means unbounded — one thread per buffer, the historical behavior. Note the cap is **per process**, so a framework running one `TransferEngine` per TP rank multiplies it by the rank count. Capping can cut registration time substantially when a batch holds many large GPU buffers. Registration is CPU-bound, so a reasonable value is `cores / processes-per-node` — on a 192-core node running 8 ranks, around 16. Oversubscribing costs more than undersubscribing, and the result also depends on the order the caller passes buffers in, so a poorly chosen cap can be slower than unbounded — hence opt-in.
- `MC_EFA_NIC_SELECTION` Which NICs the EFA transport registers a buffer on. `local` (the default) restricts **device** memory to the NICs the topology reports as closest to that GPU — 2 EFA devices per GPU on p6-b300.48xlarge, 4 on p5.48xlarge. Those are the NICs `Topology::selectDevice()` picks for that buffer on every first attempt, so narrowing the registration does not change steady-state bandwidth, while EFA charges device-memory registration in proportion to the device bytes already registered on the same libfabric domain, so it cuts registration time by close to the fan-out ratio (p6-b300.48xlarge with vLLM TP8: slowest rank 274 s → 9 s). It applies to every MR chunk, including device buffers split at the 4 KB-page PTE budget (about 88 GiB), whose chunks are divided among the local NICs. `all` registers every buffer on every NIC; set it only if a device buffer must be able to retry over a non-local NIC. Host memory is unaffected. Combine with `MC_MAX_CONCURRENT_REG_MR`, which bounds a different variable: this reduces the cost per registration, that one reduces how many run at once.
- `MC_RDMA_NIC_SELECTION` Which HCAs the RDMA transport registers a buffer on. `all` (the default) registers every buffer on every opened HCA. `local` registers **GPU** memory only on the HCAs the topology prefers for that GPU (equally close HCAs are all kept, so this is not necessarily one HCA per GPU); the other HCAs keep their slots in the published key arrays with zero keys, which device selection skips. It applies to every MR chunk, including buffers split at the device `max_mr_size`. An explicit `cuda:N` location is used as given; `*` is resolved from the pointer. A GPU location with no opened preferred HCA fails registration rather than silently falling back to every HCA. Host memory (`cpu:N`, NUMA-segmented buffers, unresolved `*`) keeps every HCA. Set it when registering many GPU buffers on many HCAs is a startup bottleneck. It is opt-in because only the preferred HCAs can serve a transfer touching that buffer, which caps a single buffer at its rail group's bandwidth and removes failover to other rails. Every peer that reads such a buffer must skip HCAs without an MR during device selection, so all processes must run a version that includes that check.
- `MC_EFA_CQ_THREADS` Cap on the number of CQ polling threads in the EFA transport, default value 1 (which already reaches ~99.9% of peak throughput). Pollers busy-wait, so each extra thread costs a full core. Set 0 to lift the cap (one poller per EFA device). Values above the device count are ignored
- `MC_FORCE_HCA` Force to use RDMA as the active transport, return error if no HCA has been found.
- `MC_FORCE_MNNVL` Force to use Multi-Node NVLink as the active transport regardless whether RDMA devices are installed.
- `MC_FORCE_MUSA` (MUSA only) Force the `musa` GPU IPC transport even when RDMA devices are installed. `MC_FORCE_MNNVL` remains accepted as a compatibility alias in MUSA builds.
- `MC_INTRANODE_NVLINK` Enable intra-node NVLink transport. When both `MC_INTRANODE_NVLINK` and `MC_FORCE_MNNVL` are set, `MC_INTRANODE_NVLINK` takes precedence rather than returning an error.
- `MC_USE_NVLINK_IPC` How GPU memory is shared over NVLink. `0` uses fabric (MNNVL) memory where every visible GPU supports it; any other value uses CUDA IPC. Unset keeps each component's default: the NVLink transport and HOST_NUMA allocations use fabric memory when supported, while the Device API P2P transport, Mooncake PG and the HIP transport use IPC.
- `MC_NVLINK_REMAP_IDLE_SEC` controls automatic reclamation of imported peer mappings in both classic NVLink transports (`nvlink` and `nvlink_intra`). The default is 60 seconds. Values above 86400 are capped and invalid values fall back to 60. Set it to `0` to disable automatic reclamation.
  The idle window starts when the last copy releases its mapping. The worker scans four times per window and can also release replaced mappings once their last copy completes. This allows a surviving process to release memory held on an exited peer's GPU. Outstanding transfers must still be polled to completion or drained. A live CUDA IPC exporter must wait for importers to close their mappings before freeing the allocation. An idle timeout alone cannot guarantee this ordering.
- `MC_MUSA_IPC_OPEN_DEVICE` (`musa` transport only) Select the device context used to open imported IPC memory. The default `current` preserves the caller's context; `metadata` is an opt-in that uses the runtime-visible logical ordinal advertised by the remote buffer. With `metadata`, every peer must map each logical ordinal to the same physical GPU. `MTHREADS_VISIBLE_DEVICES` is a container-toolkit setting and is not used by Mooncake to infer this mapping.
- `MC_MUSA_COPY_API` (`musa` transport only) Select `auto` (default), `transfer_batch`, or `default`. On MUSA SDK 5.2 or newer, `auto` uses `muMemoryTransferBatchAsync` when every copy in a batch meets `MC_MUSA_TRANSFER_BATCH_MIN_BYTES`; `default` uses per-slice CUDA-compatible copies.
- `MC_MUSA_TRANSFER_BATCH_MIN_BYTES` (`musa` transport only) Minimum copy size selected by `MC_MUSA_COPY_API=auto`. The default is 1048576 (1 MiB).
- `MC_FORCE_TCP` Force to use TCP as the active transport regardless whether RDMA devices are installed. Takes precedence over `MC_FORCE_SHM`.
- `MC_FORCE_SHM` Opt in to POSIX SHM (or hugetlbfs-backed SHM via `allocateSharedMemory(..., SharedMemoryOptions)`) for same-host DRAM copies of buffers allocated with `allocateSharedMemory`. Default off. With `-DENABLE_MULTI_PROTOCOL=ON`, SHM is installed alongside RDMA/TCP (`rdma,shm` / `tcp,shm`). Without multi-protocol, SHM is the only transport (skip RDMA/TCP auto-install), like `MC_FORCE_TCP`. `MC_FORCE_TCP` is handled first in `init` and returns before SHM install. Alternative: `installTransport("shm")`, which logs a WARNING if it overwrites a non-empty rdma/tcp protocol. Objects are created `0600` (same UID). `freeSharedMemory` unlinks the object; `SIGKILL` leftovers in `/dev/shm` or on the hugetlbfs mount are not reaped (hugetlbfs files continue to reserve hugepages — do not wipe all `mooncake_*` on start). A peer `free`+`allocate` that reuses the same virtual address is remapped after the name disappears; a new address still needs a fresh `BufferDesc` (see `MC_TE_METADATA_REFRESH_INTERVAL_SECONDS`).
- `MC_MIN_RPC_PORT` Specifies the minimum port number for RPC service. The default value is 15000.
- `MC_MAX_RPC_PORT` Specifies the maximum port number for RPC service. The default value is 17000.
- `MC_PATH_ROUNDROBIN` Use round-robin mode in RDMA path selection. Enabled by default (`true`); set to `0` or `false` to disable.
- `WITH_NVIDIA_PEERMEM` Set to `1`, `ON`, or `TRUE` to register GPU memory with `ibv_reg_mr()` directly (requires the `nvidia-peermem` kernel module), or to `0` to use the DMA-BUF path without it. When unset, Mooncake uses `ibv_reg_mr()` if a peer-memory module (`nvidia-peermem` or `nv_peer_mem`) is loaded and DMA-BUF otherwise. `MC_RDMA_DATA_DIRECT=1` takes precedence for the classic RDMA transport.
- `MC_RDMA_DATA_DIRECT` Set to `1` to enable NVIDIA Data Direct for CUDA device memory in the classic RDMA transport (default: disabled). Overrides `WITH_NVIDIA_PEERMEM`. Requires a [supported platform](https://docs.nvidia.com/multi-node-nvlink-systems/grace-blackwell-cx8-gpudirect-rdma-guide/platform_software_and_configuration.html), compatible runtime `libmlx5`, and compatible NICs selected with `MC_TE_FILTERS` or custom topology. Unsupported configurations fail without fallback.
- `MC_RDMA_DATA_DIRECT_PAIRING` Set to `1` (with `MC_RDMA_DATA_DIRECT=1`) to pair each GPU with the NICs whose Data Direct function shares the GPU's PCI root and to keep all other NICs out of that GPU's HCA list. Fail-closed: topology discovery is rejected when any NIC reports no Data Direct function or any GPU has no paired NIC, instead of falling back to PCIe distance (default: disabled).
- `MC_HIP_STREAM_PRIORITY` ROCm only. `high` opts HIP transfer streams into the device's greatest supported stream priority; unset or `default` preserves normal priority. Set it before creating the first stream pool. Invalid values warn and retain the default. Streams remain nonblocking. Priority is a scheduling hint, not a preemption guarantee; measure copy latency and compute interference on your workload before enabling it.
- `MC_HIP_KFD_PIN_FIX` ROCm only. amdgpu drivers before amdgpu-dkms 6.19.14 charge a NIC's dma-buf pin of HIP device memory to the free VRAM that `hipMemGetInfo` reports and new allocations draw from, so registering a large buffer can leave too little for kernel loads. With `1` (the default), the first HIP registration probes the driver by pinning one page of a private 64 MiB allocation through dma-buf, and if it miscounts, Mooncake holds one page-sized `ibv_reg_mr()` MR per registered allocation (needs the amdgpu peer-memory client) to keep free VRAM exact. `force` holds them without probing; `0` disables the workaround. Cost: each registered HIP allocation takes one extra MR, always on the first NIC that accepts it rather than spread across NICs, until its last registered buffer is released. A few large KV allocations add a few entries, but many distinct `hipMalloc` allocations can fill a small MR table (for example on Ionic NICs); once that `ibv_reg_mr()` fails, anchors are turned off for the process and the double charge returns.
- `MC_ENDPOINT_STORE_TYPE` Choose FIFO Endpoint Store (`FIFO`) or Sieve Endpoint Store (`SIEVE`), default is `SIEVE`.
- `MC_TCP_ENABLE_CONNECTION_POOL` Reuse TCP connections across transfers to the same peer. Enabled by default: instead of opening a fresh socket per transfer, work for one peer runs over a bounded set of connection lanes (`MC_TCP_LANES_PER_PEER`, default 4), which keeps high-concurrency TCP traffic from exhausting the initiator's ephemeral port range. A lane's socket is reused only after a cleanly completed exchange; a connection whose protocol stream went dirty is closed and re-established. Set to `0` (or `false`/`no`) to restore one connection per transfer.
- `MC_TCP_MAX_QUEUED_BYTES_PER_PEER` Optional byte limit for work waiting in each TCP connection group's transfer queue or pending admission. Active lanes are excluded because their count is already bounded by `MC_TCP_LANES_PER_PEER`. Endpoint refresh may keep retiring groups alive alongside the current group, so this is not a single aggregate limit across endpoint generations. Exceeding the limit fails the new transfer with `QUEUE_FULL`; confirm the caller's retry and failure behavior before enabling it, because frameworks may escalate this terminal transfer failure to a request or peer-session failure. Admission is per transfer item rather than atomic across a multi-request batch: a later rejection does not roll back earlier admitted items. Callers that use synchronous batch APIs must not treat a nonzero return as proof that no destination bytes changed or that every source buffer is immediately reusable. Unset or `0` disables the byte limit.
- `MC_TCP_SLICE_SIZE` The segmentation granularity (in bytes) of TCP transport for splitting large transfers into socket read/write operations. Corresponds to `MC_SLICE_SIZE` for RDMA. Default value 65536 (64KB).
- `MC_TCP_DSCP` Optional 6-bit DiffServ Code Point (`0`–`63`) applied as `IP_TOS` / `IPV6_TCLASS` (`dscp << 2`) on TCP transport client sockets (before connect), listening sockets (covering `SYN-ACK` packets), and accepted server sockets (including `IP_TOS` on Linux IPv4-mapped IPv6 sockets) for network QoS classification. Unset or invalid values disable DSCP marking.
- `MC_TCP_ENABLE_BIND_SRC` Set to `1` (`true`/`yes`/`on`/`enable`) to bind outbound TCP transport client sockets to the local source IP from the Transfer Engine's RPC metadata before connecting, using `IP_BIND_ADDRESS_NO_PORT` when supported so ephemeral port assignment is deferred to `connect()`. Under the new RPC mapping (non-P2P metadata without `MC_LEGACY_RPC_PORT_BINDING`), each rank must set `MC_TCP_BIND_ADDRESS` explicitly; otherwise `install()` uses the auto-selected address from `findLocalIpAddresses()[0]` and logs a warning. Only a local IP literal is accepted (hostnames are rejected), and `install()` verifies it with a probe `bind()` so empty, unspecified (`0.0.0.0`/`::`), or non-local addresses fail early without falling back to unbound sockets. This binds the source IP rather than an interface (`SO_BINDTODEVICE`); final egress interface selection still follows OS routing policy, so steering traffic onto a specific NIC on multi-NIC hosts requires source-based `ip rule` routing (and strict `rp_filter` can cause connections to hang without matching routes). Disabled by default.
- `MC_TCP_PROTO` When set to `1`, TCP initiators use the legacy unacknowledged framing even against servers that support acknowledged framing (protocol v2). Under v2 (the default against v2-capable servers), a WRITE completes only after the receiver confirms the payload has been applied to destination memory, and server-side rejections surface as failed transfers instead of silent data loss. Use this variable only as a rollback escape hatch during mixed-version upgrades.
- `MC_TE_METRIC` Enable Transfer Engine metrics (`1`, `true`, `yes`, `on`). Disabled by default. Turns on the periodic latency/throughput log line and the [Prometheus metrics](#metrics).
- `MC_TE_METRIC_INTERVAL_SECONDS` Interval in seconds for the periodic metrics log line. Default value 5. Must be positive.
- `MC_TE_METRIC_HTTP_PORT` Port for the metrics HTTP server. Default value 0, which disables the server.
- `MC_TE_METRIC_HTTP_HOST` Bind address for the metrics HTTP server. Default value `0.0.0.0`.
- `MC_TE_METRIC_HTTP_THREADS` Number of metrics HTTP server threads. Default value 1.
- `MC_TE_PATH_STATS` Enable the in-process [per-path statistics](#per-path-statistics) (`1` or `true`). Disabled by default; independent of `MC_TE_METRIC`.
- `MC_TE_PATH_STATS_WINDOW_MS` Length of the per-path statistics window in milliseconds, rounded up to a whole number of slices. Default value 10000, valid range 1 to 3600000.
- `MC_TE_PATH_STATS_SLICES` Number of slices the window rolls by. A slice lasts the window divided by this number, rounded up to whole milliseconds, and the window uses as many slices as it then needs, which can be fewer: a 10 ms window in 600 slices uses 10 slices of 1 ms, a 1000 ms window 500 slices of 2 ms. Default value 10, valid range 1 to 600.
- `MC_TE_PATH_STATS_MAX` Maximum number of paths with their own statistics, counting those of transports destroyed since; further paths share one overflow entry. Default value 1024, valid range 0 to 1048576.

## C++ API Reference

For the complete C++ API reference, see [Transfer Engine C++ API](../../api-reference/cpp/index).

(metrics)=
## Metrics

The Classic Transfer Engine can export Prometheus metrics on the same
endpoints, in the same formats, as TENT:

| Endpoint | Content |
|----------|---------|
| `/metrics` | Prometheus text format |
| `/metrics/summary` | One-line summary |
| `/metrics/json` | JSON |
| `/health` | `OK` |

The exporter is part of `WITH_METRICS` (on by default) and ships in the
release wheels. Nothing is collected or served until you set `MC_TE_METRIC=1`
to collect and `MC_TE_METRIC_HTTP_PORT` to serve. `USE_TENT` is not required.

The metrics follow TENT's read/write split, units and buckets, under a
`mooncake_te_` prefix:

| Metric Name | Type | Description |
|-------------|------|-------------|
| `mooncake_te_{read,write}_bytes_total` | Counter | Bytes transferred by completed tasks |
| `mooncake_te_{read,write}_requests_total` | Counter | Tasks that completed, failed, were canceled or timed out |
| `mooncake_te_{read,write}_failures_total` | Counter | Tasks that failed or were canceled |
| `mooncake_te_{read,write}_timeouts_total` | Counter | Tasks that timed out (separate from failures) |
| `mooncake_te_{read,write}_latency_us` | Histogram | Latency of completed tasks, in microseconds |
| `mooncake_te_{read,write}_size_bytes` | Histogram | Size of completed tasks, in bytes |

### What is recorded

The metrics count engine tasks (one `TransferRequest` or one grouped scatter
task). An eligible task is recorded once when the shared status-query or
batch-free path first observes it `COMPLETED`, `FAILED`, `CANCELED` or
`TIMEOUT`.
Timeouts increment requests and timeouts, but not failures. A later completion
does not change the recorded outcome or add successful bytes or latency.
A timeout does not stop in-flight work or make transfer buffers safe to reclaim.
Queries may come from application task or batch polling,
`freeBatchID()`, or the deferred batch cleanup worker. Successful-task latency
runs from submission to that observation, so it includes observation delay,
potentially including the cleanup worker's 100 ms wait between passes. With
`USE_EVENT_DRIVEN_COMPLETION`, the completion callback saves the completion
timestamp and outcome, and latency ends at that timestamp whenever the
callback has already stamped the task, whether a poll or a free records it.
The task is counted once a later status poll, `freeBatchID()` call, or
cleanup-worker pass observes it finished, not when the callback runs.
Counting does not require the batch to be freed: a free attempt records the
finished tasks it walks even if another task or an unwinding callback keeps
the batch busy.

Not every submitted task is recorded. A task is missed if no status call,
`freeBatchID()` call, or cleanup pass sees it finish, or if the transport
refuses it before creating any slice. Cleanup may record tasks after the
application stops polling, but it does not guarantee coverage of every
abandoned task. Failure ratios cover recorded tasks only. Include both
failures and timeouts when computing the overall unsuccessful-task ratio.

(per-path-statistics)=
### Per-path statistics

With `MC_TE_PATH_STATS=1`, the Classic Transfer Engine also keeps windowed
statistics per path, a path being one installed transport and one target
segment. They are not exported to Prometheus; in-process cost estimators read
them with `TransferEngine::getPathStats(segment)` (by handle or by segment
name; the name form never fetches remote metadata) or `listPathStats()`.

Each snapshot carries the bytes of tasks submitted on the path that are not
terminal yet (`inflight_bytes`), and for each of 13 size classes (class `i`
holds tasks of `[4 KiB << i, 4 KiB << (i + 1))` bytes; class 0 also holds
smaller tasks and class 12 everything from 16 MiB up) the count, bytes,
latency sum and sum of squares of completed tasks plus the number of failed,
canceled or timed-out tasks, summed over the last
`MC_TE_PATH_STATS_WINDOW_MS`. A task is recorded once, by the status query,
`freeBatchID()` call or cleanup pass that first observes it terminal, as for
the metrics above. Unlike the metrics, latency ends when the last slice of
the task completes in every build, for transports that report slice
completions as they happen (RDMA, TCP and most others), so a caller that
polls the tasks of a batch in order does not add its delay to later tasks.
A task that the transport refuses before creating any slice records nothing;
freeing its batch gives back its in-flight bytes. A grouped scatter task whose
requests target several segments is not attributed to any path. TENT is not
covered yet.

### Caveats

- If the port cannot be bound, the error is logged and metrics are still
  collected in-process. The bind is not retried.
- Each shared object that embeds `libtransfer_engine` has its own registry. If
  a process loads both `mooncake.engine` and `mooncake.store`, only the first
  to start serves the port.

### Example

With [`transfer_engine_bench`](#example-transfer-engine-bench) over TCP and an
[HTTP metadata server](#http-metadata-server) on `:8080`:

```bash
META=http://127.0.0.1:8080/metadata

# Target
MC_TE_METRIC=1 ./transfer_engine_bench --mode=target --protocol=tcp \
  --metadata_server=$META --local_server_name=127.0.0.1:12345

# Initiator
MC_TE_METRIC=1 MC_TE_METRIC_HTTP_PORT=9201 \
  ./transfer_engine_bench --mode=initiator --protocol=tcp \
    --metadata_server=$META --local_server_name=127.0.0.1:12346 \
    --segment_id=127.0.0.1:12345 --operation=read --duration=30

# While the initiator runs
curl -s http://127.0.0.1:9201/metrics | grep '^mooncake_te_read_'
```

Per-transfer throughput over a window (the latency sum is in microseconds):

```promql
increase(mooncake_te_read_size_bytes_sum[2m])
  / (increase(mooncake_te_read_latency_us_sum[2m]) / 1e6)
```

## Task Congestion Diagnostics

:::{toctree}
:maxdepth: 1

Task Congestion Queries <task-congestion-status-api>
Adaptive Congestion Control <adaptive-congestion-control-startup-config>
:::

## Supported Protocols

:::{toctree}
:maxdepth: 1

Supported Protocols <../../getting_started/supported-protocols>
:::

## Benchmark and Tuning Guide

:::{toctree}
:maxdepth: 1

Benchmarking & Tuning <transfer-engine-bench-tuning>
:::

## Completion notification

:::{toctree}
:maxdepth: 1

Completion Notification <completion-notification>
:::
