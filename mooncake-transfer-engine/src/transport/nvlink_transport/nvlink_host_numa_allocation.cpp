// Copyright 2024 KVCache.AI

#include "transport/nvlink_transport/nvlink_host_numa_allocation.h"

#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <mutex>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>

#include <glog/logging.h>
#include <numa.h>
#include <unistd.h>

namespace mooncake {
namespace {

Status cudaFailure(const char* stage, CUresult result) {
    return Status::Memory(std::string(stage) + " failed with CUDA result " +
                          std::to_string(static_cast<int>(result)));
}

Status missingDriverFunction(const char* name) {
    return Status::InvalidArgument(
        std::string("missing CUDA driver adapter: ") + name);
}

bool isPowerOfTwo(size_t value) {
    return value != 0 && (value & (value - 1)) == 0;
}

// Free pages kept on the node beyond the allocation itself, so the kernel's
// own reserves do not make cuMemCreate fall short.
constexpr size_t kHostNumaFreeHeadroom = size_t{1} << 30;

// Reads the bytes of "Node <id> <field>: <value> kB" from a node's meminfo.
bool nodeMeminfoBytes(const std::string& meminfo, const std::string& field,
                      size_t& bytes) {
    std::istringstream lines(meminfo);
    std::string line;
    while (std::getline(lines, line)) {
        std::istringstream words(line);
        std::string node_word, node_id, name;
        unsigned long long kib = 0;
        if (!(words >> node_word >> node_id >> name >> kib)) continue;
        if (name == field + ":") {
            bytes = static_cast<size_t>(kib) * 1024;
            return true;
        }
    }
    return false;
}

CUmemAllocationProp hostNumaProp(int numa_node) {
    CUmemAllocationProp prop = {};
    prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    prop.location.type = CU_MEM_LOCATION_TYPE_HOST_NUMA;
    prop.location.id = numa_node;
    prop.requestedHandleTypes = CU_MEM_HANDLE_TYPE_FABRIC;
    return prop;
}

}  // namespace

struct NvlinkHostNumaAllocation::OwnedRangeRegistry {
    struct Entry {
        size_t length;
        DriverApi api;
        bool releasing = false;
        size_t registration_pins = 0;
    };

    std::mutex mutex;
    std::unordered_map<void*, Entry> ranges;
};

NvlinkHostNumaAllocation::OwnedRangeRegistry&
NvlinkHostNumaAllocation::OwnedRanges() {
    static auto* registry = new OwnedRangeRegistry();
    return *registry;
}

NvlinkHostNumaAllocation::DriverApi
NvlinkHostNumaAllocation::ProductionDriverApi() {
    return DriverApi{
        MOONCAKE_CUDA_SYMBOL(cuDeviceGetCount),
        MOONCAKE_CUDA_SYMBOL(cuDeviceGet),
        MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute),
        MOONCAKE_CUDA_SYMBOL(cuMemGetAllocationGranularity),
        MOONCAKE_CUDA_SYMBOL(cuMemCreate),
        MOONCAKE_CUDA_SYMBOL(cuMemAddressReserve),
        MOONCAKE_CUDA_SYMBOL(cuMemMap),
        MOONCAKE_CUDA_SYMBOL(cuMemSetAccess),
        MOONCAKE_CUDA_SYMBOL(cuMemUnmap),
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree),
        MOONCAKE_CUDA_SYMBOL(cuMemRelease),
        MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle),
        MOONCAKE_CUDA_SYMBOL(cuMemExportToShareableHandle),
        MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRetain),
        MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease),
        MakeHostNumaPagesFree,
    };
}

Status NvlinkHostNumaAllocation::PlanHostNumaReclaim(
    int numa_node, const std::string& meminfo, size_t length,
    HostNumaReclaimPlan& plan) {
    size_t file_bytes = 0;
    size_t shmem_bytes = 0;
    if (!nodeMeminfoBytes(meminfo, "MemFree", plan.free_bytes) ||
        !nodeMeminfoBytes(meminfo, "FilePages", file_bytes) ||
        !nodeMeminfoBytes(meminfo, "Shmem", shmem_bytes)) {
        return Status::InvalidArgument(
            "NUMA node " + std::to_string(numa_node) +
            " meminfo lacks MemFree, FilePages or Shmem");
    }
    // Shmem is counted in FilePages but cannot be dropped without swap.
    plan.reclaimable_bytes =
        file_bytes > shmem_bytes ? file_bytes - shmem_bytes : 0;
    plan.reclaim_bytes = 0;
    if (length > std::numeric_limits<size_t>::max() - kHostNumaFreeHeadroom)
        return Status::InvalidArgument("HOST_NUMA allocation length overflows");
    const size_t needed = length + kHostNumaFreeHeadroom;
    if (plan.free_bytes >= needed) return Status::OK();
    if (plan.free_bytes + plan.reclaimable_bytes < needed) {
        return Status::Memory(
            "HOST_NUMA allocation of " + std::to_string(length) +
            " bytes does not fit NUMA node " + std::to_string(numa_node) +
            ": " + std::to_string(plan.free_bytes) + " bytes free and " +
            std::to_string(plan.reclaimable_bytes) +
            " bytes of reclaimable page cache");
    }
    plan.reclaim_bytes = needed - plan.free_bytes;
    return Status::OK();
}

Status NvlinkHostNumaAllocation::MakeHostNumaPagesFree(int numa_node,
                                                       size_t length) {
    std::ifstream file("/sys/devices/system/node/node" +
                       std::to_string(numa_node) + "/meminfo");
    // Without per-node accounting cuMemCreate is the only judge.
    if (!file) return Status::OK();
    std::stringstream meminfo;
    meminfo << file.rdbuf();
    HostNumaReclaimPlan plan;
    Status status = PlanHostNumaReclaim(numa_node, meminfo.str(), length, plan);
    if (!status.ok() || plan.reclaim_bytes == 0) return status;

    if (numa_available() < 0) return Status::OK();
    struct bitmask* allowed = numa_get_mems_allowed();
    const bool node_allowed =
        allowed != nullptr && numa_bitmask_isbitset(allowed, numa_node);
    if (allowed != nullptr) numa_bitmask_free(allowed);
    if (!node_allowed) return Status::OK();

    // cuMemCreate on HOST_NUMA takes only free pages and fails with out of
    // memory instead of reclaiming page cache, as a node that recently read
    // model weights is full of. Faulting in anonymous pages bound to the node
    // makes the kernel reclaim that cache; the plan above checked that enough
    // of it is reclaimable.
    LOG(INFO) << "Reclaiming " << plan.reclaim_bytes
              << " bytes of page cache on NUMA node " << numa_node
              << " for a HOST_NUMA allocation of " << length << " bytes ("
              << plan.free_bytes << " bytes free)";
    void* scratch = numa_alloc_onnode(plan.reclaim_bytes, numa_node);
    if (scratch == nullptr)
        return Status::Memory("failed to map pages to reclaim on NUMA node " +
                              std::to_string(numa_node));
    const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    auto* bytes = static_cast<volatile char*>(scratch);
    for (size_t offset = 0; offset < plan.reclaim_bytes; offset += page)
        bytes[offset] = 0;
    numa_free(scratch, plan.reclaim_bytes);
    return Status::OK();
}

bool NvlinkHostNumaAllocation::RegisterOwnedRange(void* base, size_t length,
                                                  const DriverApi& api) {
    if (base == nullptr || length == 0) return false;
    auto& registry = OwnedRanges();
    std::lock_guard<std::mutex> lock(registry.mutex);
    try {
        return registry.ranges
            .emplace(base, OwnedRangeRegistry::Entry{length, api})
            .second;
    } catch (...) {
        return false;
    }
}

bool NvlinkHostNumaAllocation::ReleaseOwnedRange(void* base, size_t length) {
    auto& registry = OwnedRanges();
    std::lock_guard<std::mutex> lock(registry.mutex);
    auto entry = registry.ranges.find(base);
    if (entry == registry.ranges.end() || entry->second.length != length ||
        entry->second.registration_pins == 0)
        return false;
    --entry->second.registration_pins;
    return true;
}

NvlinkHostNumaAllocation::OwnedRangeResult
NvlinkHostNumaAllocation::AcquireOwnedRange(void* base, size_t length,
                                            DriverApi* api) {
    const uintptr_t begin = reinterpret_cast<uintptr_t>(base);
    if (!api || !base || !length ||
        length > std::numeric_limits<uintptr_t>::max() - begin)
        return OwnedRangeResult::kInvalid;
    auto& registry = OwnedRanges();
    std::lock_guard<std::mutex> lock(registry.mutex);
    auto entry = registry.ranges.find(base);
    if (entry != registry.ranges.end()) {
        if (entry->second.length != length) return OwnedRangeResult::kInvalid;
        if (entry->second.releasing) return OwnedRangeResult::kUnavailable;
        if (entry->second.registration_pins ==
            std::numeric_limits<size_t>::max())
            return OwnedRangeResult::kError;
        try {
            *api = entry->second.api;
        } catch (...) {
            return OwnedRangeResult::kError;
        }
        ++entry->second.registration_pins;
        return OwnedRangeResult::kPinned;
    }
    const uintptr_t end = begin + length;
    for (const auto& [owned_base, entry] : registry.ranges) {
        const uintptr_t owned_begin = reinterpret_cast<uintptr_t>(owned_base);
        const uintptr_t owned_end = owned_begin + entry.length;
        if (begin < owned_end && owned_begin < end)
            return OwnedRangeResult::kInvalid;
    }
    return OwnedRangeResult::kNotOwned;
}

bool NvlinkHostNumaAllocation::IsOwnedRangeBase(void* base) {
    auto& registry = OwnedRanges();
    std::lock_guard<std::mutex> lock(registry.mutex);
    return registry.ranges.count(base) != 0;
}

Status NvlinkHostNumaAllocation::DiscoverHostNumaNodes(
    std::vector<int>& numa_nodes) {
    return DiscoverHostNumaNodesWithDriverApi(ProductionDriverApi(),
                                              numa_nodes);
}

Status NvlinkHostNumaAllocation::ValidateVisibleGpuFabricSupportWithDriverApi(
    const DriverApi& api, std::vector<CUdevice>& visible_devices) {
    visible_devices.clear();
    // Same meaning as in NvlinkTransport: only MC_USE_NVLINK_IPC=0 keeps
    // fabric memory, any other value selects IPC.
    const char* nvlink_ipc = std::getenv("MC_USE_NVLINK_IPC");
    if (nvlink_ipc != nullptr && std::strcmp(nvlink_ipc, "0") != 0)
        return Status::NotSupportedTransport(
            "MC_USE_NVLINK_IPC disables Fabric allocations");
    if (!api.device_get_count) return missingDriverFunction("cuDeviceGetCount");
    if (!api.device_get) return missingDriverFunction("cuDeviceGet");
    if (!api.device_get_attribute)
        return missingDriverFunction("cuDeviceGetAttribute");

    int device_count = 0;
    CUresult result = api.device_get_count(&device_count);
    if (result != CUDA_SUCCESS) return cudaFailure("cuDeviceGetCount", result);
    if (device_count <= 0)
        return Status::DeviceNotFound("no visible CUDA device");

    try {
        visible_devices.reserve(static_cast<size_t>(device_count));
    } catch (...) {
        return Status::Memory("failed to record visible CUDA devices");
    }
    for (int ordinal = 0; ordinal < device_count; ++ordinal) {
        CUdevice device;
        result = api.device_get(&device, ordinal);
        if (result != CUDA_SUCCESS) return cudaFailure("cuDeviceGet", result);

        int vmm_supported = 0;
        result = api.device_get_attribute(
            &vmm_supported,
            CU_DEVICE_ATTRIBUTE_VIRTUAL_MEMORY_MANAGEMENT_SUPPORTED, device);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuDeviceGetAttribute(VMM)", result);

        int fabric_supported = 0;
        result = api.device_get_attribute(
            &fabric_supported, CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED,
            device);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuDeviceGetAttribute(Fabric)", result);
        if (!vmm_supported || !fabric_supported)
            return Status::NotSupportedTransport(
                "a visible CUDA device lacks VMM or Fabric handle support");

#if CUDA_VERSION >= 12090
        int host_numa_vmm_supported = 0;
        result = api.device_get_attribute(
            &host_numa_vmm_supported,
            CU_DEVICE_ATTRIBUTE_HOST_NUMA_VIRTUAL_MEMORY_MANAGEMENT_SUPPORTED,
            device);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuDeviceGetAttribute(HOST_NUMA VMM)", result);
        if (!host_numa_vmm_supported)
            return Status::NotSupportedTransport(
                "a visible CUDA device lacks HOST_NUMA VMM support");
#endif

        visible_devices.push_back(device);
    }
    return Status::OK();
}

Status NvlinkHostNumaAllocation::DiscoverHostNumaNodesWithDriverApi(
    const DriverApi& api, std::vector<int>& numa_nodes) {
    numa_nodes.clear();
    std::vector<CUdevice> visible_devices;
    Status status =
        ValidateVisibleGpuFabricSupportWithDriverApi(api, visible_devices);
    if (!status.ok()) return status;

    for (CUdevice device : visible_devices) {
        int numa_node = -1;
        CUresult result = api.device_get_attribute(
            &numa_node, CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID, device);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuDeviceGetAttribute(HOST_NUMA_ID)", result);
        if (numa_node < 0)
            return Status::Numa(
                "a visible CUDA device has no GPU-local host NUMA node");
        numa_nodes.push_back(numa_node);
    }

    std::sort(numa_nodes.begin(), numa_nodes.end());
    numa_nodes.erase(std::unique(numa_nodes.begin(), numa_nodes.end()),
                     numa_nodes.end());
    for (int numa_node : numa_nodes) {
        size_t ignored = 0;
        status = GetAllocationGranularityWithDriverApi(numa_node, api, ignored);
        if (!status.ok()) {
            numa_nodes.clear();
            return status;
        }
    }
    return Status::OK();
}

Status NvlinkHostNumaAllocation::GetAllocationGranularity(int numa_node,
                                                          size_t& granularity) {
    return GetAllocationGranularityWithDriverApi(
        numa_node, ProductionDriverApi(), granularity);
}

Status NvlinkHostNumaAllocation::GetAllocationGranularityWithDriverApi(
    int numa_node, const DriverApi& api, size_t& granularity) {
    granularity = 0;
    if (numa_node < 0)
        return Status::InvalidArgument("host NUMA node must be non-negative");
    if (!api.mem_get_allocation_granularity)
        return missingDriverFunction("cuMemGetAllocationGranularity");

    CUmemAllocationProp prop = hostNumaProp(numa_node);
    CUresult result = api.mem_get_allocation_granularity(
        &granularity, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM);
    if (result != CUDA_SUCCESS)
        return cudaFailure("cuMemGetAllocationGranularity(HOST_NUMA)", result);
    if (!isPowerOfTwo(granularity)) {
        granularity = 0;
        return Status::Memory(
            "HOST_NUMA allocation granularity is not a power of two");
    }
    return Status::OK();
}

CUdevice NvlinkHostNumaAllocation::GpuLocalToNode(
    int numa_node, const DriverApi& api, const std::vector<CUdevice>& devices) {
    for (CUdevice device : devices) {
        int node = -1;
        if (api.device_get_attribute(&node, CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID,
                                     device) == CUDA_SUCCESS &&
            node == numa_node)
            return device;
    }
    return -1;
}

Status NvlinkHostNumaAllocation::Create(
    int numa_node, size_t requested_length, size_t required_va_alignment,
    std::unique_ptr<NvlinkHostNumaAllocation>& allocation) {
    return CreateWithDriverApi(numa_node, requested_length,
                               required_va_alignment, ProductionDriverApi(),
                               allocation);
}

Status NvlinkHostNumaAllocation::CreateWithDriverApi(
    int numa_node, size_t requested_length, size_t required_va_alignment,
    const DriverApi& api,
    std::unique_ptr<NvlinkHostNumaAllocation>& allocation) {
    if (allocation)
        return Status::InvalidArgument("allocation output must be empty");
    if (requested_length == 0)
        return Status::InvalidArgument(
            "HOST_NUMA allocation length must be greater than zero");
    if (!api.mem_create) return missingDriverFunction("cuMemCreate");
    if (!api.mem_address_reserve)
        return missingDriverFunction("cuMemAddressReserve");
    if (!api.mem_map) return missingDriverFunction("cuMemMap");
    if (!api.mem_set_access) return missingDriverFunction("cuMemSetAccess");
    if (!api.mem_unmap) return missingDriverFunction("cuMemUnmap");
    if (!api.mem_address_free) return missingDriverFunction("cuMemAddressFree");
    if (!api.mem_release) return missingDriverFunction("cuMemRelease");
    if (!api.device_primary_ctx_retain)
        return missingDriverFunction("cuDevicePrimaryCtxRetain");
    if (!api.device_primary_ctx_release)
        return missingDriverFunction("cuDevicePrimaryCtxRelease");

    std::vector<CUdevice> visible_devices;
    Status status =
        ValidateVisibleGpuFabricSupportWithDriverApi(api, visible_devices);
    if (!status.ok()) return status;

    size_t granularity = 0;
    status = GetAllocationGranularityWithDriverApi(numa_node, api, granularity);
    if (!status.ok()) return status;

    size_t alignment =
        required_va_alignment == 0 ? granularity : required_va_alignment;
    if (!isPowerOfTwo(alignment) || alignment < granularity ||
        alignment % granularity != 0) {
        return Status::InvalidArgument(
            "required VA alignment must be a power-of-two multiple of CUDA "
            "granularity");
    }
    const size_t remainder = requested_length % alignment;
    size_t length = requested_length;
    if (remainder != 0) {
        const size_t padding = alignment - remainder;
        if (length > std::numeric_limits<size_t>::max() - padding)
            return Status::InvalidArgument(
                "HOST_NUMA allocation length overflows during alignment");
        length += padding;
    }

    std::vector<CUmemAccessDesc> access_descs;
    try {
        access_descs.reserve(visible_devices.size() + 1);
    } catch (...) {
        return Status::Memory("failed to allocate CUDA access descriptors");
    }
    CUmemAccessDesc host_access = {};
    host_access.location.type = CU_MEM_LOCATION_TYPE_HOST_NUMA;
    host_access.location.id = numa_node;
    host_access.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
    access_descs.push_back(host_access);
    for (CUdevice device : visible_devices) {
        CUmemAccessDesc device_access = {};
        device_access.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        device_access.location.id = device;
        device_access.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
        access_descs.push_back(device_access);
    }

    auto owner = std::unique_ptr<NvlinkHostNumaAllocation>(
        new NvlinkHostNumaAllocation());
    owner->length_ = length;
    owner->numa_node_ = numa_node;
    owner->driver_api_ = api;

    auto rollback = [&](Status cause) {
        Status cleanup = owner->Release();
        if (!cleanup.ok()) {
            allocation = std::move(owner);
            return Status::Memory(cause.ToString() + "; rollback incomplete: " +
                                  cleanup.ToString());
        }
        return cause;
    };

    // When a peer imports the Fabric handle, the driver routes the mapping
    // through a GPU of this process that sits on the memory's socket, if the
    // process holds a context on one; otherwise through whichever GPU it has,
    // and every access then also crosses the host's CPU-to-CPU link at less
    // than half the rate. Keep such a context alive for as long as the
    // allocation can be imported.
    const CUdevice local_gpu = GpuLocalToNode(numa_node, api, visible_devices);
    if (local_gpu >= 0) {
        CUcontext context = nullptr;
        CUresult result = api.device_primary_ctx_retain(&context, local_gpu);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuDevicePrimaryCtxRetain", result);
        owner->local_gpu_ = local_gpu;
        owner->context_retained_ = true;
    }

    if (api.make_host_numa_pages_free) {
        Status pages = api.make_host_numa_pages_free(numa_node, length);
        if (!pages.ok()) return rollback(pages);
    }

    CUmemAllocationProp prop = hostNumaProp(numa_node);
    CUmemGenericAllocationHandle handle;
    CUresult result = api.mem_create(&handle, length, &prop, 0);
    if (result != CUDA_SUCCESS)
        return rollback(cudaFailure("cuMemCreate", result));
    owner->allocation_handle_ = static_cast<uint64_t>(handle);
    owner->handle_owned_ = true;

    CUdeviceptr ptr = 0;
    result = api.mem_address_reserve(&ptr, length, alignment, 0, 0);
    if (result != CUDA_SUCCESS)
        return rollback(cudaFailure("cuMemAddressReserve", result));
    owner->base_ = reinterpret_cast<void*>(ptr);
    owner->address_reserved_ = true;

    result = api.mem_map(ptr, length, 0, handle, 0);
    if (result != CUDA_SUCCESS)
        return rollback(cudaFailure("cuMemMap", result));
    owner->mapped_ = true;

    result = api.mem_set_access(ptr, length, access_descs.data(),
                                access_descs.size());
    if (result != CUDA_SUCCESS)
        return rollback(cudaFailure("cuMemSetAccess", result));

    if (!RegisterOwnedRange(owner->base_, owner->length_, api))
        return rollback(
            Status::Memory("failed to register HOST_NUMA owned range"));
    owner->owned_range_registered_ = true;
    allocation = std::move(owner);
    return Status::OK();
}

NvlinkHostNumaAllocation::~NvlinkHostNumaAllocation() {
    Status status = Release();
    if (!status.ok())
        LOG(ERROR) << "NvlinkHostNumaAllocation cleanup failed: " << status;
}

Status NvlinkHostNumaAllocation::Release() {
    const CUdeviceptr ptr = reinterpret_cast<CUdeviceptr>(base_);
    auto& registry = OwnedRanges();
    std::unique_lock<std::mutex> registry_lock(registry.mutex, std::defer_lock);
    if (owned_range_registered_) {
        registry_lock.lock();
        auto entry = registry.ranges.find(base_);
        if (entry == registry.ranges.end() || entry->second.length != length_)
            return Status::Memory("HOST_NUMA owned-range provenance missing");
        if (entry->second.registration_pins != 0)
            return Status::Memory("HOST_NUMA allocation is still registered");
        entry->second.releasing = true;
    }
    if (mapped_) {
        CUresult result = driver_api_.mem_unmap(ptr, length_);
        if (result != CUDA_SUCCESS) return cudaFailure("cuMemUnmap", result);
        mapped_ = false;
    }
    if (address_reserved_) {
        CUresult result = driver_api_.mem_address_free(ptr, length_);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuMemAddressFree", result);
        address_reserved_ = false;
        base_ = nullptr;
    }
    if (owned_range_registered_) {
        // Keep address-free and provenance removal atomic to new owners that
        // may reserve the same VA. A later handle-release retry owns no VA.
        registry.ranges.erase(reinterpret_cast<void*>(ptr));
        owned_range_registered_ = false;
    }
    if (registry_lock.owns_lock()) registry_lock.unlock();
    if (handle_owned_) {
        const auto handle =
            static_cast<CUmemGenericAllocationHandle>(allocation_handle_);
        // Project policy treats a non-success result as retaining ownership,
        // so a later close can retry the same release stage.
        CUresult result = driver_api_.mem_release(handle);
        if (result != CUDA_SUCCESS) return cudaFailure("cuMemRelease", result);
        handle_owned_ = false;
        allocation_handle_ = 0;
    }
    if (context_retained_) {
        CUresult result = driver_api_.device_primary_ctx_release(local_gpu_);
        if (result != CUDA_SUCCESS)
            return cudaFailure("cuDevicePrimaryCtxRelease", result);
        context_retained_ = false;
        local_gpu_ = -1;
    }
    length_ = 0;
    numa_node_ = -1;
    return Status::OK();
}

}  // namespace mooncake

#endif  // MOONCAKE_NVLINK_HOST_NUMA_ENABLED
