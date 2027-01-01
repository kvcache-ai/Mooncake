// Copyright 2026 KVCache.AI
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

#include "tent/platform/sunrise.h"
#include "tent/runtime/segment.h"

#include <algorithm>
#include <cctype>
#include <dirent.h>
#include <dlfcn.h>
#include <fstream>
#include <infiniband/verbs.h>
#include <limits.h>
#include <numa.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>
#include "tent/common/utils/prefault.h"
#include <glog/logging.h>
#ifdef TENT_TANG_HAS_DMABUF_API
#include <tang.h>
#endif
#include <tang_runtime_api.h>

namespace mooncake {
namespace tent {

static inline uintptr_t alignPage(uintptr_t address) {
    const static size_t kPageSize = 4096;
    return address & ~(kPageSize - 1);
}

static inline std::string genCpuNodeName(int node) {
    if (node >= 0) return "cpu:" + std::to_string(node);
    return kWildcardLocation;
}

static inline std::string genCudaNodeName(int node) {
    if (node >= 0) return "cuda:" + std::to_string(node);
    return kWildcardLocation;
}

static bool isIbDeviceAccessible(struct ibv_device* device) {
    char device_path[PATH_MAX];
    struct stat st;

    snprintf(device_path, sizeof(device_path), "/dev/infiniband/%s",
             device->dev_name);
    if (stat(device_path, &st) != 0) return false;
    if (!S_ISCHR(st.st_mode)) return false;
    if (access(device_path, R_OK | W_OK) != 0) return false;
    return true;
}

static bool checkIbDevicePort(struct ibv_context* context, uint8_t port_num) {
    struct ibv_port_attr port_attr;
    if (ibv_query_port(context, port_num, &port_attr) != 0) return false;
    if (port_attr.gid_tbl_len == 0) return false;
    if (port_attr.state != IBV_PORT_ACTIVE) return false;
    return true;
}

static bool isIbDeviceAvailable(struct ibv_device* device) {
    if (!isIbDeviceAccessible(device)) return false;
    struct ibv_context* context = ibv_open_device(device);
    if (!context) return false;
    struct ibv_device_attr device_attr;
    if (ibv_query_device(context, &device_attr) != 0) {
        ibv_close_device(context);
        return false;
    }
    bool has_active_port = false;
    for (uint8_t port = 1; port <= device_attr.phys_port_cnt; ++port) {
        if (checkIbDevicePort(context, port)) {
            has_active_port = true;
            break;
        }
    }
    ibv_close_device(context);
    return has_active_port;
}

static std::vector<Topology::NicEntry> listInfiniBandDevices() {
    int num_devices = 0;
    std::vector<Topology::NicEntry> devices;
    struct ibv_device** device_list = ibv_get_device_list(&num_devices);
    if (!device_list || num_devices <= 0) return {};

    for (int i = 0; i < num_devices; ++i) {
        std::string device_name = ibv_get_device_name(device_list[i]);
        if (!isIbDeviceAvailable(device_list[i])) continue;

        char path[PATH_MAX + 32];
        char resolved_path[PATH_MAX];
        snprintf(path, sizeof(path), "/sys/class/infiniband/%s/../..",
                 device_name.c_str());
        if (realpath(path, resolved_path) == NULL) continue;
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
    ibv_free_device_list(device_list);
    return devices;
}

static void discoverCpuTopology(std::vector<Topology::NicEntry>& nic_list,
                                std::vector<Topology::MemEntry>& mem_list) {
    DIR* dir = opendir("/sys/devices/system/node");
    struct dirent* entry;
    if (dir == NULL) return;
    while ((entry = readdir(dir))) {
        const char* prefix = "node";
        if (entry->d_type != DT_DIR ||
            strncmp(entry->d_name, prefix, strlen(prefix)) != 0) {
            continue;
        }
        int numa_node = atoi(entry->d_name + strlen(prefix));
        Topology::MemEntry mem_entry;
        mem_entry.name = "cpu:" + std::to_string(numa_node);
        mem_entry.numa_node = numa_node;
        mem_entry.type = Topology::MEM_HOST;
        int nic_id = 0;
        for (const auto& device : nic_list) {
            if (device.numa_node == numa_node) {
                mem_entry.device_list[0].push_back(nic_id++);
            } else {
                mem_entry.device_list[2].push_back(nic_id++);
            }
        }
        mem_list.push_back(std::move(mem_entry));
    }
    (void)closedir(dir);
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

static int getNumaNodeFromPciDevice(const std::string& pci_bdf) {
    std::ifstream file("/sys/bus/pci/devices/" + pci_bdf + "/numa_node");
    int numa_node = -1;
    if (!(file >> numa_node)) return -1;
    return numa_node;
}

static int getPciDistance(const char* bus1, const char* bus2) {
    char buf[PATH_MAX];
    char path1[PATH_MAX];
    char path2[PATH_MAX];
    snprintf(buf, sizeof(buf), "/sys/bus/pci/devices/%s", bus1);
    if (!realpath(buf, path1)) return -1;
    snprintf(buf, sizeof(buf), "/sys/bus/pci/devices/%s", bus2);
    if (!realpath(buf, path2)) return -1;

    const char* ptr1 = path1;
    const char* ptr2 = path2;
    while (*ptr1 && *ptr1 == *ptr2) {
        ++ptr1;
        ++ptr2;
    }
    int distance = 0;
    for (; *ptr1; ++ptr1) distance += (*ptr1 == '/');
    for (; *ptr2; ++ptr2) distance += (*ptr2 == '/');
    return distance;
}

static void discoverSunriseTopology(
    const std::vector<Topology::NicEntry>& nic_list,
    std::vector<Topology::MemEntry>& mem_list) {
    int device_count = 0;
    if (tangGetDeviceCount(&device_count) != tangSuccess || device_count <= 0) {
        return;
    }

    for (int i = 0; i < device_count; ++i) {
        Topology::MemEntry entry;
        entry.name = "cuda:" + std::to_string(i);
        entry.numa_node = -1;
        entry.type = Topology::MEM_CUDA;
        char pci_bus_id[32] = {};
        auto err = tangDeviceGetPCIBusId(pci_bus_id, sizeof(pci_bus_id), i);
        std::vector<int> distances(nic_list.size(), -1);
        int min_distance = INT_MAX;
        if (err == tangSuccess) {
            for (char* ch = pci_bus_id; *ch; ++ch)
                *ch = static_cast<char>(
                    std::tolower(static_cast<unsigned char>(*ch)));
            entry.pci_bus_id = pci_bus_id;
            entry.numa_node = getNumaNodeFromPciDevice(entry.pci_bus_id);
            for (size_t nic = 0; nic < nic_list.size(); ++nic) {
                distances[nic] = getPciDistance(
                    nic_list[nic].pci_bus_id.c_str(), pci_bus_id);
                // An unresolved sysfs path is unknown, never the closest NIC.
                if (distances[nic] >= 0)
                    min_distance = std::min(min_distance, distances[nic]);
            }
        } else {
            LOG(WARNING) << "tangDeviceGetPCIBusId for device " << i << ": "
                         << tangGetErrorString(err);
        }
        for (int nic = 0; nic < (int)nic_list.size(); ++nic) {
            size_t rank = 2;
            if (distances[nic] >= 0) {
                if (distances[nic] == min_distance)
                    rank = 0;
                else if (entry.numa_node >= 0 &&
                         nic_list[nic].numa_node == entry.numa_node)
                    rank = 1;
            }
            entry.device_list[rank].push_back(nic);
        }
        mem_list.push_back(std::move(entry));
    }
}

Status SunrisePlatform::probe(std::vector<Topology::NicEntry>& nic_list,
                              std::vector<Topology::MemEntry>& mem_list) {
    auto detected_nic = listInfiniBandDevices();
    filterInfiniBandDevices(detected_nic);
    for (auto& entry : detected_nic) nic_list.push_back(entry);
    insertFallbackMemEntry((int)nic_list.size(), mem_list);
    discoverCpuTopology(nic_list, mem_list);
    discoverSunriseTopology(nic_list, mem_list);
    return Status::OK();
}

namespace {
#ifdef TENT_TANG_HAS_DMABUF_API
// Load the driver lazily: older Tang installations lack the export symbol.
auto dmaBufExporter() {
    static const auto fn = [] {
        using Export = decltype(&taMemGetHandleForAddressRange);
        static const std::unique_ptr<void, int (*)(void*)> driver(
            dlopen("libtang.so.1", RTLD_NOW | RTLD_LOCAL), dlclose);
        return driver ? reinterpret_cast<Export>(dlsym(
                            driver.get(), "taMemGetHandleForAddressRange"))
                      : nullptr;
    }();
    return fn;
}
#endif

int deviceForPointer(void* addr, bool require_unique = false) {
    tangPointerAttributes attributes{};
    // A different device's allocation can look like unregistered host memory
    // even when the attribute query succeeds.
    auto query = [&] {
        return tangPointerGetAttributes(&attributes, addr) == tangSuccess &&
               attributes.type == tangMemoryTypeDevice;
    };
    int owner = query() ? attributes.device : -1;
    if (owner >= 0 && !require_unique) return owner;
    int saved = -1, count = 0;
    if (tangGetDevice(&saved) != tangSuccess ||
        tangGetDeviceCount(&count) != tangSuccess)
        return -1;
    for (int d = 0; d < count; ++d) {
        if (d == saved) continue;
        if (tangSetDevice(d) != tangSuccess) {
            if (!require_unique) continue;
            owner = -1;
            break;
        }
        if (query()) {
            if (owner >= 0 && owner != attributes.device) {
                owner = -1;
                break;
            }
            owner = attributes.device;
            if (!require_unique) break;
        }
    }
    if (tangSetDevice(saved) != tangSuccess) {
        LOG(ERROR) << "Failed to restore Tang device " << saved;
        if (require_unique) return -1;
    }
    return owner;
}
}  // namespace

Status SunrisePlatform::resolveRegistration(BufferDesc& desc,
                                            const std::string& requested,
                                            const SegmentDesc& local) {
    // Different Tang devices can allocate the same VA. TENT keys buffers by VA.
    const LocationParser owner(requested);
    int device = owner.index();
    if ((owner.type() != "cuda" && owner.type() != "npu") || device < 0)
        device = deviceForPointer(reinterpret_cast<void*>(desc.addr), true);
    if (device < 0)
        return Status::InvalidArgument(
            "Ambiguous Sunrise address; specify cuda:<device>");
    desc.location = genCudaNodeName(device);
    if (desc.length > UINT64_MAX - desc.addr)
        return Status::InvalidArgument("Invalid Sunrise range");
    // SegmentTracker orders by base, but ranges may be nested.
    for (const auto& existing : local.getMemory().buffers) {
        if (existing.addr >= desc.addr + desc.length) break;
        if ((existing.addr >= desc.addr ||
             desc.addr - existing.addr < existing.length) &&
            existing.location != desc.location)
            return Status::InvalidArgument(
                "Sunrise range already registered on another device");
    }
    return Status::OK();
}

MemoryType SunrisePlatform::sourceMemoryType(SegmentDesc* local,
                                             const Request& req) {
    // Probing a host pointer would switch through every Tang device.
    if (local) {
        auto* buf = local->findBuffer(reinterpret_cast<uint64_t>(req.source),
                                      req.length);
        if (buf && buf->location.starts_with("cuda:")) return MTYPE_CUDA;
        if (buf && buf->location.starts_with("cpu:")) return MTYPE_CPU;
    }
    return Platform::getLoader().getMemoryType(req.source);
}

MemoryType SunrisePlatform::getMemoryType(void* addr) {
    return deviceForPointer(addr) >= 0 ? MTYPE_CUDA : MTYPE_CPU;
}

bool SunrisePlatform::supportsDmabuf() {
#ifdef TENT_TANG_HAS_DMABUF_API
    return dmaBufExporter() != nullptr;
#else
    return false;
#endif
}

Status SunrisePlatform::exportDmabuf(void* addr, size_t length,
                                     DmabufExport& out) {
    return exportDeviceDmabuf(addr, length, -1, out);
}

Status SunrisePlatform::exportDeviceDmabuf(void* addr, size_t length,
                                           int device, DmabufExport& out) {
    out = DmabufExport{};
    if (!addr || !length ||
        length > UINTPTR_MAX - reinterpret_cast<uintptr_t>(addr))
        return Status::InvalidArgument("Invalid Sunrise DMA-BUF range");
#ifdef TENT_TANG_HAS_DMABUF_API
    if (auto export_range = dmaBufExporter()) {
        if (device < 0) device = deviceForPointer(addr, true);
        if (device < 0)
            return Status::InvalidArgument("Not Sunrise device memory");
        int saved = -1;
        if (tangGetDevice(&saved) != tangSuccess ||
            (saved != device && tangSetDevice(device) != tangSuccess))
            return Status::InternalError(
                "Cannot select Sunrise DMA-BUF device");
        const auto address = reinterpret_cast<uintptr_t>(addr);
        DmabufExport handle;
        DmabufExportGuard guard{handle};
        handle.close_fd = true;
        auto result = export_range(&handle.fd, address, length,
                                   TA_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD, 0);
        if (saved != device && tangSetDevice(saved) != tangSuccess)
            return Status::InternalError("Cannot restore Sunrise device");
        if (result == TANG_ERROR_NOT_SUPPORTED)
            return Status::NotImplemented("Sunrise DMA-BUF unavailable");
        if (result != TANG_SUCCESS || handle.fd < 0)
            return Status::InternalError("Sunrise DMA-BUF export failed: " +
                                         std::to_string(result));
        // Tang rounds down to the host page containing the requested address.
        handle.offset = address % getpagesize();
        out = handle;
        handle.fd = -1;
        return Status::OK();
    }
#endif
    return Status::NotImplemented("Tang DMA-BUF export API unavailable");
}

const std::vector<RangeLocation> SunrisePlatform::getLocation(
    void* start, size_t len, bool skip_prefault) {
    std::vector<RangeLocation> entries;

    const int device = deviceForPointer(start);
    if (device >= 0) {
        entries.push_back({(uint64_t)start, len, genCudaNodeName(device)});
        return entries;
    }

    const static size_t kPageSize = 4096;
    uintptr_t aligned_start = alignPage((uintptr_t)start);
    int n =
        (uintptr_t(start) - aligned_start + len + kPageSize - 1) / kPageSize;
    std::vector<void*> pages(n);
    std::vector<int> status(n);
    for (int i = 0; i < n; i++) {
        pages[i] = reinterpret_cast<void*>(aligned_start + i * kPageSize);
    }

    if (!skip_prefault) {
        prefaultBeforeProbe(pages.data(), n, aligned_start, "SunrisePlatform");
    }

    int rc = numa_move_pages(0, n, pages.data(), nullptr, status.data(), 0);
    if (rc != 0) {
        entries.push_back({(uint64_t)start, len, kWildcardLocation});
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
    return entries;
}

}  // namespace tent
}  // namespace mooncake
