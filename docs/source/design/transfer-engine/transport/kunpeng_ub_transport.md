# Kunpeng UB Transport for Mooncake

This document describes how to build and use Mooncake with Kunpeng UB (Unified Bus) transport support using URMA (Unified Remote Memory Access).

## Overview

UB (Unified Bus) is a transport protocol at the same abstraction layer as RDMA, CXL, NVLink, and TCP, providing a flexible transport solution that can be selected at the application layer. Currently, UB protocol has two open-source implementations:

- **URMA (Unified Remote Memory Access)**: Provides a unified programming abstraction and core semantic layer for upper-layer applications. It offers unified APIs and semantic interfaces for remote shared memory access and operations, leveraging the low-latency, high-bandwidth characteristics of the UB protocol.
  - URMA open-source repository: https://atomgit.com/openeuler/umdk

- **OBMM (Ownership Based Memory Management)**: A kernel memory management system for supernode environments, supporting cross-node physical memory sharing. It provides efficient remote memory access capabilities through a kernel module (obmm.ko) and a user-space library (libobmm.so).
  - OBMM open-source repository: https://atomgit.com/openeuler/obmm

## Prerequisites

### 1. Hardware and Operating System

- **Hardware Platform**: Kunpeng 950 CPU with native UB interconnect architecture
- **OS Version**: openEuler 24.03 (LTS-SP3) [Download link](https://www.openeuler.openatom.cn/zh/download/#openEuler%2024.03%20LTS%20SP3)

### 2. URMA Dependencies

Install UMDK (URMA development package):

```bash
# Install via yum
yum install umdk-urma-devel

# Or build from source
git clone https://atomgit.com/openeuler/umdk.git
cd umdk
mkdir build && cd build
cmake ..
make -j$(nproc)
sudo make install
```

### 3. Build Dependencies

```bash
# Ubuntu/Debian
sudo apt-get update
sudo apt-get install -y \
    build-essential \
    cmake \
    git \
    libgflags-dev \
    libgoogle-glog-dev \
    libjsoncpp-dev \
    libnuma-dev \
    libibverbs-dev \
    libboost-dev \
    libcurl4-openssl-dev \
    libgtest-dev \
    libmsgpack-dev \
    libxxhash-dev \
    libyaml-cpp-dev \
    pybind11-dev \
    python3-dev
```

## Building Mooncake with UB Support

### 1. Clone the Repository

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
git submodule update --init --recursive
```

### 2. Build with UB Enabled

```bash
mkdir build && cd build

cmake .. \
    -DUSE_UB=ON \
    -DURMA_INCLUDE_DIR=/usr/include \
    -DURMA_LIBRARY=/usr/lib64/liburma.so \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo

make -j$(nproc)
```

### 3. Install Python Package

```bash
# Copy built modules to wheel directory
cp mooncake-integration/engine.cpython-*.so ../mooncake-wheel/mooncake/
cp mooncake-integration/store.cpython-*.so ../mooncake-wheel/mooncake/
cp mooncake-common/libasio.so ../mooncake-wheel/mooncake/

# Install with pip
pip install -e ../mooncake-wheel --no-build-isolation
```

## Verification

### Check UB Transport Registration

```bash
# Check if UB transport is registered
./mooncake_server --list-transports
# Expected output: rdma, tcp, nvlink, ub
```

### Test UB Transport Initialization

```python
from mooncake.engine import TransferEngine

te = TransferEngine()
result = te.initialize('127.0.0.1', 'P2PHANDSHAKE', 'ub', '')
print(f'Initialize result: {result}')  # Should be 0

# You should see logs like:
# URMA module init success
# found 1 devices.
# device_name : urma0 EID : 01:02:03:04:05:06:07:08:09:0a:0b:0c:0d:0e:0f:10
```

## Usage

### Single Node Benchmark Test

```bash
# Terminal 1: Target (receiver)
./transfer_engine_bench \
    --mode=target \
    --protocol=ub \
    --device_name=urma0 \
    --local_server_name=127.0.0.1 \
    --metadata_server=P2PHANDSHAKE

# Terminal 2: Initiator (sender)
./transfer_engine_bench \
    --mode=initiator \
    --protocol=ub \
    --device_name=urma0 \
    --metadata_server=P2PHANDSHAKE \
    --segment_size=8388608 \
    --batch_size=1 \
    --segment_id=127.0.0.1:$PORT
```

### Multi-device Benchmark Test

```bash
# Auto-discovery of multiple URMA devices
./transfer_engine_bench \
    --protocol=ub \
    --device_name=urma0,urma1,urma2,urma3
```

### UBoE (RM Mode)

UBoE (UnifiedBus over Ethernet) carries UB messages over Ethernet/IP and requires URMA's RM (Reliable Message) mode. Native UB keeps RC (Reliable Connection) by default. Select RM with `MC_UB_TRANS_MODE=rm` (also `RM`/`1`) on both target and initiator before the UB transport is constructed.

UBoE support requires a UBoE-capable device with URMA RM support, for example a Huawei SDI 6.0 platform.

| Mode | URMA transport | Channel establishment | Use case |
|------|----------------|-----------------------|----------|
| RC (default) | `URMA_TM_RC` | `urma_import_jetty()` + `urma_bind_jetty()` | Native UB |
| RM | `URMA_TM_RM` | `urma_import_jetty()` only | UBoE |

In RM mode, jfs/jfr use `URMA_TM_RM` and `depth = min(device capability, 2048)`. UBoE devices report `max_jfs_depth` / `max_jfr_depth` = 2047; RC keeps 2048. The channel is established by `urma_import_jetty()` alone; `urma_bind_jetty()` / `urma_unbind_jetty()` are RC-only.

## OBMM Load/Store Backend

The UB transport also has an OBMM backend. Instead of posting work requests to a URMA device, it copies data with the CPU through OBMM shared-memory devices (`/dev/obmm_shmdev*`): a peer's device is reached through the mirror device that importing it created on this host, and the process's own exported device is mapped directly. Copies finish inside `submitTransfer()`. The protocol name stays `ub`, so Mooncake Store and other callers use it unchanged.

The backend uses memory that the deployment has already exported and imported with OBMM. It does not call libobmm and does not create or release OBMM devices.

### Build

The OBMM backend is built with the UB transport and needs no library beyond what `USE_UB` already uses:

```bash
cmake .. -DUSE_UB=ON
```

The backend is chosen at runtime with `MC_UB_BACKEND` (see below); without it the transport runs URMA as before.

### Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `MC_UB_BACKEND` | `urma` | Set to `obmm` to run the OBMM backend. Every process of a cluster must use the same backend: a handshake from a process of the other backend is rejected, and a transfer to a segment of the other backend fails. |
| `MC_UB_OBMM_DEV_PATH` | (required) | The local exported device, for example `/dev/obmm_shmdev1`. Memory that Mooncake Store allocates for protocol `ub` (its global segment and its local buffer) comes from this device, so the device must hold `global_segment_size` plus `local_buffer_size`. An allocation that does not fit fails instead of falling back to DRAM. |
| `MC_UB_OBMM_DEV_SIZE` | from sysfs | Device size in bytes. By default it is read from `/sys/devices/obmm/obmm_shmdev<id>/size`. |
| `MC_UB_OBMM_PEER_MAP` | (empty) | Mirrors for peer devices: `peerhost:/dev/peerdev=/dev/localmirror,...`. `peerhost` is compared with the host part of the peer's segment name. Only listed devices are opened, so another process on the same host needs an entry naming its device (mapping to itself) as well. |
| `MC_UB_OBMM_PEER_MAP_FILE` | (empty) | A cluster-wide JSON file of mirrors, used when `MC_UB_OBMM_PEER_MAP` is not set. Each node keeps the rows that name it as a reader. |
| `MC_UB_OBMM_COPY_THREADS` | `4` | Threads that share one large copy. `1` disables parallel copies. |
| `MC_UB_OBMM_PARALLEL_THRESHOLD` | `1048576` | Copies at least this many bytes are split across the copy threads. |

The JSON file maps each exporting host and device to the mirror each reader host uses:

```json
{
  "192.168.1.161": {
    "/dev/obmm_shmdev2": {
      "192.168.1.162": "/dev/obmm_shmdev10",
      "192.168.1.163": "/dev/obmm_shmdev6"
    }
  }
}
```

With this file, host `192.168.1.162` reads `/dev/obmm_shmdev2` of `192.168.1.161` through its local `/dev/obmm_shmdev10`.

### Behavior

- **Telling the backends apart.** An OBMM segment publishes its device with the eid `obmm:<device path>`, and an OBMM handshake names the backend in its payload (`{"ub_backend":"obmm",...}`). URMA sends neither, and neither do older versions. The receiver of a handshake rejects a peer of the other backend before it looks up any device, and a transfer to a segment of the other backend fails.
- **Handshake.** Before an OBMM process first copies through a mirror, and again when the peer republishes its segment, it sends the exporter a handshake naming the device. The exporter rejects it unless it exports that device, and otherwise replies with the device's size, which must equal the mirror's size. A mirror that fails this check, or an exporter that cannot be reached, fails the transfer instead of copying. Equal sizes do not prove that the mirror maps that device, so the peer map must still be correct.
- **What peers can reach.** A registered buffer that lies in a mapping of the exported device is published with its offset in the device, and peers reach it through their mirror. The transport finds the offset from the process's mappings (`/proc/self/maps`), so it does not matter which component mapped the device. Any other registered buffer can be used as the local side of a transfer but is not reachable by peers.
- **Mooncake Store.** Store needs no OBMM-specific setting: it allocates `ub` memory through the UB allocator, which takes it from the exported device under this backend. Store's HugeTLB segments (`MC_STORE_USE_HUGEPAGE`) bypass that allocator and would not be reachable by peers, so leave them off with this backend.
- **Caching.** Every device, including the local exported one, is mapped noncacheable (`O_SYNC`). OBMM keeps no cache coherence across nodes, and a cacheable mapping would need `obmm_set_ownership()` around each access, which this backend does not manage.
- **Re-export.** When a peer republishes its segment, for example after restarting, the next transfer follows the new descriptor. Mappings still used by in-flight copies stay valid until those copies finish.
- **Batch reads.** Copies finish inside submit, so per-key batches add bookkeeping without overlapping any work. Callers that accept one result per target segment can pass `prefer_alloc_in_same_node` to the multi-buffer Store APIs, which group the keys of each target into one batch.
- **Consistency.** OBMM provides no hardware cache coherence across nodes. Store publishes an object only after its put completes, and every copy ends with a memory barrier.

## Unit Tests

Run the UB transport unit tests:

```bash
./build/mooncake-transfer-engine/tests/ub_transport_test
```

Run the same suite against UBoE with RM mode:

```bash
MC_UB_TRANS_MODE=rm ./build/mooncake-transfer-engine/tests/ub_transport_test \
    --metadata_server=P2PHANDSHAKE \
    --device_name=<uboe-device>
```

The test suite includes:

| Test | Description |
|------|-------------|
| `MultiWrite` | Multiple write operations |
| `MultipleRead` | Multiple read operations with data integrity check |
| `RMModeMatchesEnvironment` | `rmMode()` matches `MC_UB_TRANS_MODE` |

You can also run all unit tests via CTest:

```bash
cd build && ctest --output-on-failure
```

Environment variables for test configuration:

```bash
export MC_METADATA_SERVER=P2PHANDSHAKE     # default
export MC_LOCAL_SERVER_NAME=127.0.0.1:12345  # default
```

## Technical Details

### UB Transport Architecture

```
┌─────────────────────────────────────────────────────┐
│                   UbTransport                       │
├─────────────────────────────────────────────────────┤
│  UrmaContext (per device)                          │
│  ├── urma_device   (URMA device handle)            │
│  ├── urma_context  (URMA context)                 │
│  ├── urma_jfce     (URMA jetty factory create)     │
│  ├── urma_jfc      (URMA jetty factory send)       │
│  └── urma_jfr      (URMA jetty factory receive)    │
├─────────────────────────────────────────────────────┤
│  UrmaEndpoint (per connection)                     │
│  ├── urma_jetty    (URMA jetty for communication)  │
│  ├── local_jetty   (local jetty ID)                │
│  └── remote_jetty  (remote jetty ID)               │
└─────────────────────────────────────────────────────┘
```

### Key Components

1. **UbTransport**: The main transport class that manages URMA resources and endpoints
2. **UrmaContext**: Represents a URMA device context, handling device initialization and resource management
3. **UrmaEndpoint**: Represents a connection to a remote peer, handling data transfer operations
4. **mock_urma_api.cpp**: Mock implementation of URMA API for testing without real URMA hardware

### Protocol Advantages

- **Optimized for Kunpeng**: URMA is specifically optimized for Kunpeng chip on-chip interconnect
- **RDMA-like Semantics**: Provides similar memory semantics to RDMA
- **High Performance**: Leverages UB's low-latency, high-bandwidth characteristics
- **Unified Abstraction**: Offers a unified programming model for remote memory access

## Troubleshooting

### No URMA devices found

```
UbTransport: No URMA devices found
```

Solution: Verify URMA is properly installed and devices are available:
```bash
# Check URMA installation
ls /usr/lib64/liburma.so
ls /usr/include/ub/umdk/urma/urma_api.h

# Check for URMA devices
urma_admin -l
```

### URMA initialization failed

```
URMA module init failed
```

Solution: Ensure the URMA kernel module is loaded and the device is properly configured:
```bash
# Load URMA module
sudo modprobe urma

# Check module status
sudo lsmod | grep urma

# Check device status
urma_admin -l
```

### Device port inactive

```
Device urma0 port not active
```

Solution: Ensure the UB port is properly configured and active:
```bash
# Check port status
urma_admin -p urma0
```

### Missing liburma.so

```
cannot find -lurma
```

Solution: Verify URMA library is installed and in the library path:
```bash
export LD_LIBRARY_PATH=/usr/lib64:$LD_LIBRARY_PATH
```

## Conclusion

Kunpeng UB Transport provides a high-performance, optimized transport solution for Mooncake on Kunpeng 950 CPU platforms. By leveraging the UB protocol's low-latency and high-bandwidth characteristics, it offers comparable performance to RDMA while being specifically tailored for Kunpeng chip architectures.

With proper configuration and tuning, UB Transport can significantly improve the performance of distributed AI workloads, particularly for scenarios involving large-scale parameter transfers and distributed training.
