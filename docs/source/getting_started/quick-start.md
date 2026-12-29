# Quick Start

Get up and running with Mooncake in minutes.

This guide walks you through the entire flow of getting started with Mooncake:

1. **Install** Mooncake
2. **Start** the Store master and **Send a request** with the Python Store API

You can then [connect a serving framework](#connect-a-serving-framework) such as SGLang, vLLM, or TokenSpeed.

## Prerequisites

- **Python**: 3.10 or later; a virtual environment is recommended.
- **RDMA**: an RDMA driver and SDK (for example, Mellanox OFED), if you plan to use RDMA for data transfer. On ScaleFabric SHCA systems, install `shca-tools` and build with `-DUSE_SHCA=ON`.
- **CUDA**: 12.1 or later. For most CUDA-enabled use cases, such as RDMA-based KV cache transfer between GPUs or between GPU and DRAM, NVIDIA GPUDirect support is also required. You may install CUDA from [the NVIDIA downloads page](https://developer.nvidia.com/cuda-downloads).

```{note}
The default pip, build and Docker paths target NVIDIA CUDA. For other
platforms, see [Other Platforms](#other-platforms) below.
```


## Installation

Mooncake targets one stable release per month. See the
[release schedule](../community/releases.md) for candidate testing and publication.

The same package provides:

- Mooncake Store Python bindings for vLLM and SGLang HiCache integrations.
- Transfer Engine Python bindings and runtime components for direct
  `mooncake.engine.TransferEngine` usage.
- The TENT runtime and its Python bindings. `import tent` uses the native TENT
  API directly; setting `MC_USE_TENT=1` runs `mooncake.engine.TransferEngine`
  on TENT without changing the calling code.

::::{tab-set}

:::{tab-item} pip / uv
We recommend using **uv** for faster installation:

```bash
pip install --upgrade pip
pip install uv
uv pip install mooncake-transfer-engine
```

Plain `pip` also works:

```bash
pip install mooncake-transfer-engine
```

```{tip}
The default wheel targets CUDA 12.1–12.9 and includes Mooncake-EP and GPU
topology detection. For CUDA 13.0/13.1, install
`mooncake-transfer-engine-cuda13` instead.
```
:::

:::{tab-item} From Source
Clone the repository and build the default configuration:

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh

mkdir build
cd build
cmake ..
make -j
sudo make install
```

For CUDA, VRAM segments, NVMe-oF, and other backend flags, see the
[Build Guide](build.md).
:::

:::{tab-item} Docker
Published images are available on Docker Hub at
[kvcacheai/mooncake](https://hub.docker.com/r/kvcacheai/mooncake):

```bash
docker run --net=host \
    --ipc=host \
    --ulimit memlock=-1 \
    kvcacheai/mooncake:latest \
    mooncake_master
```

The multi-architecture image publishes these CUDA flavor tags:

| Tag | CUDA | Notes |
| --- | --- | --- |
| `latest` | 13 | Default flavor |
| `0.3.14` | 13 | Default flavor for this version |
| `0.3.14-cuda12` | 12 | Fixed release, recommended for production |
| `0.3.14-cuda13` | 13 | Fixed release, recommended for production |
| `cuda12` | 12 | Floating alias for the newest CUDA 12 image |
| `cuda13` | 13 | Floating alias for the newest CUDA 13 image |

For details, see
[Use Mooncake in Docker Containers](build.md#use-mooncake-in-docker-containers).
:::

::::

```{note}
If users encounter problems such as missing `lib*.so`, first install the
corresponding system runtime libraries. If the issue persists, uninstall the
package and [build the binaries manually](build.md).
```

## Other Platforms

The default path above targets NVIDIA CUDA. Use the matching wheel or source
build for other platforms. Install only one variant in an environment.

::::{tab-set}

:::{tab-item} Non-CUDA
**Prerequisites**

- Python 3.10 or later.
- Ubuntu runtime libraries: `libcurl4`, `libibverbs1`, `rdma-core`,
  `librdmacm1`, `libnuma1`, and `liburing2`.

**Installation**

```bash
sudo apt-get update && sudo apt-get install -y \
  libcurl4 libibverbs1 rdma-core librdmacm1 libnuma1 liburing2
pip install mooncake-transfer-engine-non-cuda
```
:::

:::{tab-item} Ascend NPU
**Prerequisites**

- Python 3.10 or later.
- Ascend CANN Toolkit. Source `/usr/local/Ascend/cann/set_env.sh` before
  running Mooncake. Ascend Direct (ADXL/HIXL) is the recommended path.

**Installation**

```bash
pip install mooncake-transfer-engine-npu
source /usr/local/Ascend/cann/set_env.sh
```

See [Ascend Direct Transport](../design/transfer-engine/transport/ascend_direct_transport.md)
for the recommended path. The legacy backend is documented in
[Ascend Transport](../design/transfer-engine/transport/ascend_transport.md).
For mixed GPU/NPU transfers, see
[Heterogeneous Ascend Transport](../design/transfer-engine/transport/heterogeneous_ascend.md).
There are also two detailed Chinese guides:
[Mooncake KVPool guide](https://gitcode.com/cann/hixl/wiki/Mooncake%20KVPool%E6%8C%87%E5%8D%97.md)
and
[Mooncake NPU guide](https://gitcode.com/cann/hixl/wiki/Mooncake%EF%BC%88NPU%20%E7%89%88%EF%BC%89%E5%AE%8C%E6%95%B4%E6%8C%87%E5%8D%97.md).
:::

:::{tab-item} AMD ROCm
**Prerequisites**

- Python 3.10 or later.
- ROCm / HIP SDK, with `hipcc` and runtime libraries on `PATH` (for example
  `/opt/rocm`).

**Installation**

```bash
pip install mooncake-transfer-engine-rocm
```
:::

:::{tab-item} Intel XPU
**Prerequisites**

- Python 3.10 or later; XPU-enabled PyTorch for tensor APIs.
- An Intel GPU with a compatible driver and Level Zero runtime.
- Intel oneAPI DPC++ compiler (`icpx`) and SYCL runtime. Source
  `/opt/intel/oneapi/setvars.sh` before building and running Mooncake.

**Installation**

Build from source with XPU support enabled rather than using the default
CUDA or non-CUDA wheel:

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
source /opt/intel/oneapi/setvars.sh
python -m pip install . \
  -Ccmake.define.CMAKE_C_COMPILER=icx \
  -Ccmake.define.CMAKE_CXX_COMPILER=icpx \
  -Ccmake.define.USE_TENT=ON \
  -Ccmake.define.USE_XPU=ON \
  -Ccmake.define.USE_CUDA=OFF

export ONEAPI_DEVICE_SELECTOR=level_zero:gpu
export MC_USE_TENT=1
```

XPU requires TENT; the classic Transfer Engine has no XPU support. Use `tcp`
or `rdma` for Store setup. With `rdma`, XPU memory uses dma-buf RDMA when
available and is otherwise staged through host memory. XPUs on the same node
copy directly only when the devices have peer access; across processes, this
also needs same-node IPC (same PID namespace, and Yama `ptrace_scope` 0 or 1,
or `CAP_SYS_PTRACE` for scope 2). Otherwise the copy goes through host memory
or the network path.
See {ref}`build-with-intel-xpu` and
{ref}`Intel XPU Transport <intel-xpu-transport>` for details and limitations.
:::

:::{tab-item} Moore Threads MUSA
**Prerequisites**

- Python 3.10 or later.
- MUSA SDK. Add `/usr/local/musa/lib` to `LIBRARY_PATH` and `LD_LIBRARY_PATH`.
- `mthreads-peermem` for GPUDirect RDMA.

**Installation**

```bash
pip install mooncake-transfer-engine-musa
```
:::

:::{tab-item} AWS EFA
**Prerequisites**

- An AWS instance with EFA (for example p5 or p6).
- AWS EFA driver and libfabric. Verify with `fi_info -p efa`, and keep
  `/opt/amazon/efa/lib` on `LD_LIBRARY_PATH`.
- No separate package: the default wheels include the EFA transport since
  0.3.14. Install the one that matches your CUDA version.

**Installation**

```bash
# CUDA 12
pip install mooncake-transfer-engine

# CUDA 13
pip install mooncake-transfer-engine-cuda13

# No CUDA (host memory, or Neuron HBM on Trainium)
pip install mooncake-transfer-engine-non-cuda
```

Select the transport with `protocol=efa`: `MOONCAKE_PROTOCOL=efa` in SGLang,
or `"mooncake_protocol":"efa"` in vLLM's `kv_connector_extra_config`. The
`mooncake-transfer-engine-efa*` packages are no longer needed and stop at
0.3.13.post1.

See the [EFA transport guide](../design/transfer-engine/transport/efa_transport.md)
for prerequisites and configuration.
:::

:::{tab-item} Cambricon MLU
**Prerequisites**

- Python 3.10 or later.
- Cambricon Neuware SDK. Set `NEUWARE_HOME`, or use the default
  `/usr/local/neuware`. There is no dedicated prebuilt MLU wheel yet.

**Installation**

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
mkdir build && cd build
cmake .. -DUSE_MLU=ON
make -j
sudo make install
```
:::

:::{tab-item} MetaX MACA
**Prerequisites**

- Python 3.10 or later.
- MACA SDK. Set `MACA_HOME`, or use the default `/opt/maca`.

**Installation**

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
mkdir build && cd build
cmake .. -DUSE_MACA=ON
make -j
sudo make install
```
:::

:::{tab-item} Hygon DCU
**Prerequisites**

- Python 3.10 or later.
- Hygon DTK SDK. Set `DTK_HOME`, or use the default `/opt/dtk`.

**Installation**

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
mkdir build && cd build
cmake .. -DUSE_HYGON=ON
make -j
sudo make install
```
:::

:::{tab-item} Iluvatar CoreX
**Prerequisites**

- Python 3.10 or later.
- Iluvatar CoreX SDK. Set `COREX_HOME`, or use the default `/usr/local/corex`.

**Installation**

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
mkdir build && cd build
cmake .. -DUSE_COREX=ON
make -j
sudo make install
```
:::

:::{tab-item} Biren GPU
**Prerequisites**

- Python 3.10 or later.
- Biren SUPA SDK. Set `BIREN_HOME` to the SDK root containing `supa/include`
  and `supa/lib`, or use the default `/usr/local/birensupa/all/latest`.

**Installation**

```bash
git clone https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
mkdir build && cd build
cmake .. -DUSE_SUPA=ON -DBIREN_HOME=/usr/local/birensupa/all/latest
make -j
sudo make install
```
:::


:::{tab-item} MemFabric
**Prerequisites**

- Python 3.10 or later.
- Ascend CANN Toolkit. Source `/usr/local/Ascend/cann/set_env.sh` before
  running Mooncake.
- The `MemFabric` runtime dependency, installed with `pip install memfabric_hybrid`.

**Installation**

```bash
pip install memfabric_hybrid
pip install mooncake-transfer-engine-memfabric
source /usr/local/Ascend/cann/set_env.sh
```

See [MemFabric guide Transport](../design/transfer-engine/transport/memfabric_transport.md)
for the recommended MemFabric TENT path. A detailed Chinese walkthrough, including SGLang
configuration examples, is available in the
[Mooncake (MemFabric) complete guide](https://memfabric-hybrid.readthedocs.io/zh-cn/latest/wiki/user_guide/integration/Mooncake-MemFabric-Guide/).
:::

::::

## Start Mooncake Store

If you installed with pip or from source, start the master service:

```bash
mooncake_master
```

Wait until you see a line like this in the logs:

```
Master service started on port 50051, max_threads=4, ...
```

The default RPC port is `50051`. Skip this step if the Docker command above is
already running `mooncake_master`.

## Send Your First Request

Run this single-node `put`/`get` example after `mooncake_master` is running. This example uses `P2PHANDSHAKE`, so no separate Transfer Engine metadata service is required.

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
store.setup(
    local_hostname="localhost",
    metadata_server="P2PHANDSHAKE",
    global_segment_size=512 * 1024 * 1024,
    local_buffer_size=128 * 1024 * 1024,
    protocol="tcp",
    rdma_devices="",
    master_server_addr="127.0.0.1:50051",
)

store.put("hello_key", b"Hello, Mooncake Store!")

data = store.get("hello_key")
print(data.decode())  # Output: Hello, Mooncake Store!

store.close()
```

(connect-vllm-or-sglang)=
## Connect a serving framework

Choose the integration path that matches your serving deployment.

### PD Disaggregation

PD disaggregation paths use Mooncake Transfer Engine for direct KV transfer
between prefill and decode workers. Configure these paths through the serving
framework guides, not by calling Transfer Engine APIs directly:

- [SGLang Disaggregated Serving with MooncakeTransferEngine](../deployment/integrations/sglang/pd-disaggregation.md)
- [Disaggregated Prefill-Decode with MooncakeConnector](../deployment/integrations/vllm/disagg-prefill-decode.md)
- [TokenSpeed PD disaggregation with Mooncake Transfer Engine](../deployment/integrations/tokenspeed.md#pd-disaggregation)

### Distributed KV Cache Pooling

Mooncake Store lets serving instances share cached prefixes.

| Framework | Use case | Setup guide |
|-----------|----------|-------------|
| SGLang | HiCache L3 storage backend with Mooncake Store | [SGLang HiCache Quick Start](../deployment/integrations/sglang/hicache-quick-start.md) |
| vLLM | KV cache storage and sharing with `MooncakeStoreConnector` | [vLLM KV Cache Storage & Sharing](../deployment/integrations/vllm/kv-cache-storage.md) |
| TokenSpeed | Shared L3 storage beneath the host KV cache | [TokenSpeed with Mooncake Store](../deployment/integrations/tokenspeed.md#shared-l3-kv-cache) |

## AI Coding Assistant Skills

If you use Claude Code or another coding assistant that supports reusable
skills, Mooncake provides built-in playbooks for common development tasks:

| Skill | Use it for |
|-------|------------|
| `/mooncake-troubleshoot` | Diagnose services, RDMA, environment variables, and runtime logs. |
| `/mooncake-ci-local` | Run the local checks from Linux PR CI before opening a PR. |
| `/mooncake-api` | Work with Mooncake Store, Transfer Engine, and EP/Backend Python APIs. |

Install them from the Claude Code plugin marketplace without cloning the full
repository:

```text
/plugin marketplace add kvcache-ai/Mooncake --sparse .claude-plugin
/plugin install mooncake-troubleshoot@mooncake
/plugin install mooncake-ci-local@mooncake
/plugin install mooncake-api@mooncake
```

## Next Steps

For production deployment, standalone store services, high availability,
allocation strategies, SSD offload, and runtime tuning, continue to the
[Mooncake Store Deployment & Tuning Guide](../deployment/mooncake-store-deployment-guide.md).

For API details, see the [Mooncake Store Python API](../api-reference/python/mooncake-store.md)
and [Mooncake Store design](../design/store/mooncake-store.md).
