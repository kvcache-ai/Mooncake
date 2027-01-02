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

#include "tent/platform/ascend.h"
#include "tent/common/status.h"
#include "tent/common/utils/prefault.h"
#include "tent/common/utils/random.h"

#include <acl/acl.h>
#include <glog/logging.h>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>
#include <ctype.h>
#include <dirent.h>
#include <infiniband/verbs.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unordered_set>

namespace mooncake {
namespace tent {
static std::vector<Topology::NicEntry> listInfiniBandDevices() {
    int num_devices = 0;
    std::vector<Topology::NicEntry> devices;

    struct ibv_device** device_list = ibv_get_device_list(&num_devices);
    if (!device_list || num_devices <= 0) {
        LOG(WARNING) << "No RDMA devices found, check your device installation";
        return {};
    }

    for (int i = 0; i < num_devices; ++i) {
        std::string device_name = ibv_get_device_name(device_list[i]);
        char path[PATH_MAX + 32];
        char resolved_path[PATH_MAX];
        // Get the PCI bus id for the infiniband device. Note that
        // "/sys/class/infiniband/mlx5_X/" is a symlink to
        // "/sys/devices/pciXXXX:XX/XXXX:XX:XX.X/infiniband/mlx5_X/".
        snprintf(path, sizeof(path), "/sys/class/infiniband/%s/../..",
                 device_name.c_str());
        if (realpath(path, resolved_path) == NULL) {
            PLOG(ERROR) << "realpath " << path << ":";
            continue;
        }
        std::string pci_bus_id = basename(resolved_path);

        int numa_node = -1;
        snprintf(path, sizeof(path), "%s/numa_node", resolved_path);
        std::ifstream(path) >> numa_node;

        devices.push_back(
            Topology::NicEntry{.name = device_name,
                               .pci_bus_id = std::move(pci_bus_id),
                               .type = Topology::NIC_RDMA,
                               .numa_node = numa_node});
    }
    return devices;
}

static void discoverAscendTopology(std::vector<Topology::NicEntry>& nic_list,
                                   std::vector<Topology::MemEntry>& mem_list) {
    DIR* dir = opendir("/sys/devices/system/node");
    struct dirent* entry;
    if (dir == NULL) {
        PLOG(WARNING) << "open /sys/devices/system/node failed";
        return;
    }
    while ((entry = readdir(dir))) {
        const char* prefix = "node";
        if (entry->d_type != DT_DIR ||
            strncmp(entry->d_name, prefix, strlen(prefix)) != 0) {
            continue;
        }
        int numa_node = atoi(entry->d_name + strlen(prefix));
        Topology::MemEntry entry;
        entry.name = "cpu:" + std::to_string(numa_node);
        entry.numa_node = numa_node;
        entry.type = Topology::MEM_HOST;
        int nic_id = 0;
        for (const auto& device : nic_list) {
            if (device.numa_node == numa_node) {
                entry.device_list[0].push_back(nic_id++);
            } else {
                entry.device_list[2].push_back(nic_id++);
            }
        }
        mem_list.push_back(std::move(entry));
    }
    (void)closedir(dir);
    return;
}

static void insertFallbackMemEntry(int nic_list_count,
                                   std::vector<Topology::MemEntry>& mem_list) {
    for (auto& entry : mem_list) {
        if (entry.name == kWildcardLocation) {
            entry.device_list[2].clear();
            for (int i = 0; i < nic_list_count; ++i)
                entry.device_list[2].push_back(i);
            return;
        }
    }
    Topology::MemEntry new_entry;
    new_entry.name = kWildcardLocation;
    new_entry.numa_node = -1;
    new_entry.type = Topology::MEM_HOST;
    for (int i = 0; i < nic_list_count; ++i)
        new_entry.device_list[2].push_back(i);
    mem_list.push_back(new_entry);
}

Status AscendPlatform::probe(std::vector<Topology::NicEntry>& nic_list,
                             std::vector<Topology::MemEntry>& mem_list) {
    auto detected_nic = listInfiniBandDevices();
    filterInfiniBandDevices(detected_nic);
    for (auto& entry : detected_nic) nic_list.push_back(entry);
    insertFallbackMemEntry((int)nic_list.size(), mem_list);
    discoverAscendTopology(nic_list, mem_list);
    return Status::OK();
}

static inline uintptr_t alignPage(uintptr_t address) {
    const static size_t kPageSize = 4096;
    return address & ~(kPageSize - 1);
}

static inline std::string genCpuNodeName(int node) {
    if (node >= 0) return "cpu:" + std::to_string(node);
    return kWildcardLocation;
}

MemoryType AscendPlatform::getMemoryType(void* addr) {
    if (addr == nullptr) {
        return MTYPE_CPU;
    }
    aclrtPtrAttributes attributes{};
    auto ret = aclrtPointerGetAttributes(addr, &attributes);
    if (ret != ACL_SUCCESS) {
        return MTYPE_CPU;
    }
    return attributes.location.type == ACL_MEM_LOCATION_TYPE_DEVICE ? MTYPE_CUDA
                                                                    : MTYPE_CPU;
}

const std::vector<RangeLocation> AscendPlatform::getLocation(
    void* start, size_t len, bool skip_prefault) {
    return getLocation(start, len, skip_prefault, kWildcardLocation);
}

std::vector<RangeLocation> AscendPlatform::getLocation(
    void* start, size_t len, bool skip_prefault, const std::string& location) {
    const static size_t kPageSize = 4096;
    std::vector<RangeLocation> entries;

    if (!location.empty() && location != kWildcardLocation) {
        const auto parsed_type = LocationParser(location).type();
        if (parsed_type == "npu" || parsed_type == "cpu") {
            entries.push_back({(uint64_t)start, len, location});
            return entries;
        }
        if (location == "npu" || location == "cpu") {
            entries.push_back({(uint64_t)start, len, location + ":0"});
            return entries;
        }
    }

    aclrtPtrAttributes attributes;
    auto ret = aclrtPointerGetAttributes(start, &attributes);
    if (ret != ACL_SUCCESS) {
        LOG(ERROR) << "aclrtPointerGetAttributes failed, ret:" << ret;
        entries.push_back({(uint64_t)start, len, kWildcardLocation});
        return entries;
    }
    if (attributes.location.type == ACL_MEM_LOCATION_TYPE_DEVICE) {
        int device_id = 0;
        if (aclrtGetDevice(&device_id) != ACL_ERROR_NONE) {
            device_id = 0;
        }
        entries.push_back(
            {(uint64_t)start, len, "npu:" + std::to_string(device_id)});
        return entries;
    } else if (attributes.location.type == ACL_MEM_LOCATION_TYPE_HOST) {
        entries.push_back({(uint64_t)start, len, "cpu:0"});
        return entries;
    }

    // start and end address may not be page aligned.
    uintptr_t aligned_start = alignPage((uintptr_t)start);
    int n =
        (uintptr_t(start) - aligned_start + len + kPageSize - 1) / kPageSize;
    void** pages = (void**)malloc(sizeof(void*) * n);
    int* status = (int*)malloc(sizeof(int) * n);

    for (int i = 0; i < n; i++) {
        pages[i] = (void*)((char*)aligned_start + i * kPageSize);
    }

    if (!skip_prefault) {
        prefaultBeforeProbe(pages, n, aligned_start, "AscendPlatform");
    }

    int rc = numa_move_pages(0, n, pages, nullptr, status, 0);
    if (rc != 0) {
        // PLOG(WARNING) << "Failed to get NUMA node, addr: " << start
        //               << ", len: " << len;
        entries.push_back({(uint64_t)start, len, kWildcardLocation});
        ::free(pages);
        ::free(status);
        return entries;
    }

    int node = status[0];
    uint64_t start_addr = (uint64_t)start;
    uint64_t new_start_addr;
    for (int i = 1; i < n; i++) {
        if (status[i] != node) {
            new_start_addr = alignPage((uint64_t)start) + i * kPageSize;
            entries.push_back({start_addr, size_t(new_start_addr - start_addr),
                               genCpuNodeName(node)});
            start_addr = new_start_addr;
            node = status[i];
        }
    }
    entries.push_back(
        {start_addr, (uint64_t)start + len - start_addr, genCpuNodeName(node)});
    ::free(pages);
    ::free(status);
    return entries;
}

}  // namespace tent
}  // namespace mooncake
