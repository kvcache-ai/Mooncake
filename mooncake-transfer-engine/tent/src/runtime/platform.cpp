// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/runtime/platform.h"

#include <algorithm>
#include <cstdlib>
#include <mutex>
#include <unordered_set>
#include <vector>
#include <unistd.h>

#if defined(USE_CUDA) || defined(USE_HYGON)
#include "tent/platform/cuda.h"
#elif defined(USE_HIP)
#include "tent/platform/rocm.h"
#elif defined(USE_SUNRISE)
#include "tent/platform/sunrise.h"
#elif defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || \
    defined(USE_MEMFABRIC)
#include "tent/platform/ascend.h"
#elif defined(USE_TPU)
#include "tent/platform/tpu.h"
#elif defined(USE_MLU)
#include "tent/platform/mlu.h"
#elif defined(USE_XPU)
#include "tent/platform/xpu.h"
#else
#include "tent/platform/cpu.h"
#endif

namespace mooncake {
namespace tent {

void DmabufExport::close() {
    if (!close_fd || fd < 0) return;
    const int owned_fd = fd;
    fd = -1;
    close_fd = false;
    if (::close(owned_fd) != 0) PLOG(WARNING) << "Failed to close dma-buf fd";
}

Platform::RdmaFilters Platform::rdmaFilters() const {
    if (!conf_) return {};
    const auto& keys = TentConfigKeys::all();
    return {conf_->getArray<std::string>(keys.rdma_whitelist.path),
            conf_->getArray<std::string>(keys.rdma_blacklist.path)};
}

bool Platform::RdmaFilters::selects(const std::string& device_name) const {
    const auto contains = [&](const std::vector<std::string>& names) {
        return std::find(names.begin(), names.end(), device_name) !=
               names.end();
    };
    return whitelist.empty() ? !contains(blacklist) : contains(whitelist);
}

void Platform::filterInfiniBandDevices(
    std::vector<Topology::NicEntry>& devices) const {
    const auto filters = rdmaFilters();
    devices.erase(std::remove_if(devices.begin(), devices.end(),
                                 [&](const auto& entry) {
                                     return !filters.selects(entry.name);
                                 }),
                  devices.end());
}

Platform& Platform::getLoader(std::shared_ptr<Config> conf) {
    static std::shared_ptr<Platform> g_instance;
    static std::once_flag flag;
    std::call_once(flag, [conf = std::move(conf)]() {
        const auto init_conf = conf ? conf : std::make_shared<Config>();
#if defined(USE_CUDA) || defined(USE_HYGON)
        g_instance = std::make_shared<CudaPlatform>(init_conf);
#elif defined(USE_HIP)
        g_instance = std::make_shared<RocmPlatform>(init_conf);
#elif defined(USE_SUNRISE)
        g_instance = std::make_shared<SunrisePlatform>(init_conf);
#elif defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || \
    defined(USE_MEMFABRIC)
        g_instance = std::make_shared<AscendPlatform>(init_conf);
#elif defined(USE_TPU)
        g_instance = std::make_shared<TpuPlatform>(init_conf);
#elif defined(USE_MLU)
            g_instance = std::make_shared<MluPlatform>(init_conf);
#elif defined(USE_XPU)
            g_instance = std::make_shared<XpuPlatform>(init_conf);
#else
        g_instance = std::make_shared<CpuPlatform>(init_conf);
#endif
    });
    return *g_instance;
}

Status Platform::synchronizeDevices(const Topology* topology) {
    (void)topology;
    return Status::OK();
}

Status Platform::exportDmabuf(void* addr, size_t length, DmabufExport& out) {
    (void)addr;
    (void)length;
    out = DmabufExport{};
    return Status::NotImplemented(
        "dma-buf export is not supported by this platform" LOC_MARK);
}

// Fallback for platforms without a pinned-host API: ordinary pageable
// memory (see platform.h). Page alignment is required for O_DIRECT staging.
Status Platform::allocatePinnedHost(void** pptr, size_t size) {
    if (!pptr || size == 0)
        return Status::InvalidArgument(
            "Invalid pinned host allocation" LOC_MARK);
    if (posix_memalign(pptr, 4096, size) != 0) {
        *pptr = nullptr;
        return Status::InternalError("posix_memalign failed" LOC_MARK);
    }
    return Status::OK();
}

Status Platform::freePinnedHost(void* ptr, size_t size) {
    (void)size;
    std::free(ptr);
    return Status::OK();
}

std::vector<int> Platform::topologyDeviceIndices(const Topology* topology,
                                                 Topology::MemType mem_type) {
    std::vector<int> devices;
    if (!topology) return devices;

    std::unordered_set<int> seen;
    const size_t mem_count = topology->getMemCount();
    for (size_t i = 0; i < mem_count; ++i) {
        const auto* mem =
            topology->getMemEntry(static_cast<Topology::MemID>(i));
        if (!mem || mem->type != mem_type) continue;
        LocationParser parser(mem->name);
        const int device = parser.index();
        if (device < 0 || !seen.insert(device).second) continue;
        devices.push_back(device);
    }
    return devices;
}
}  // namespace tent
}  // namespace mooncake
