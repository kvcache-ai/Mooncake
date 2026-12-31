// Copyright 2025 KVCache.AI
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

#include "tent/transport/rdma/context.h"

#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/epoll.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef USE_SHCA
#include <infiniband/shca_17b_types.h>
#endif

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <limits>
#include <memory>
#include <thread>
#include <cstdlib>
#include <dlfcn.h>

#ifdef USE_CUDA
#include "cuda_driver.h"
#include <cuda_runtime.h>
#include "tent/platform/cuda_utils.h"
#endif

#include "ib_link_speed.h"
#include "tent/common/status.h"
#include "tent/transport/rdma/endpoint_store.h"

#define MIN(lhs, rhs) lhs = std::min(lhs, rhs)
namespace mooncake {
namespace tent {
struct IbvContextDeleter {
    const IbvSymbols* verbs = nullptr;

    void operator()(ibv_context* ctx) const {
        if (ctx && verbs && verbs->ibv_close_device(ctx)) {
            PLOG(ERROR) << "ibv_close_device";
        }
    }
};
using IbvContextPtr = std::unique_ptr<ibv_context, IbvContextDeleter>;

static inline int isNullGid(union ibv_gid* gid) {
    for (int i = 0; i < 16; ++i) {
        if (gid->raw[i] != 0) return 0;
    }
    return 1;
}

static inline int querySocketID(const std::string& device_name) {
    std::string path =
        "/sys/class/infiniband/" + device_name + "/device/numa_node";
    std::ifstream file(path);
    if (file.is_open()) {
        int socket_id;
        file >> socket_id;
        file.close();
        return socket_id;
    } else {
        return 0;
    }
}

static inline int joinNonblockingPollList(int event_fd, int data_fd) {
    epoll_event event;
    memset(&event, 0, sizeof(epoll_event));

    int flags = fcntl(data_fd, F_GETFL, 0);
    if (flags == -1) {
        PLOG(ERROR) << "fcntl(F_GETFL)";
        return -1;
    }

    if (fcntl(data_fd, F_SETFL, flags | O_NONBLOCK) == -1) {
        PLOG(ERROR) << "fcntl(F_SETFL)";
        return -1;
    }

    event.events = EPOLLIN | EPOLLET;
    event.data.fd = data_fd;
    if (epoll_ctl(event_fd, EPOLL_CTL_ADD, event.data.fd, &event)) {
        PLOG(ERROR) << "epoll_ctl(EPOLL_CTL_ADD)";
        return -1;
    }

    return 0;
}

static inline int ipv6_addr_v4mapped(const struct in6_addr* a) {
    return ((a->s6_addr32[0] | a->s6_addr32[1]) |
            (a->s6_addr32[2] ^ htonl(0x0000ffff))) == 0UL ||
           /* IPv4 encoded multicast addresses */
           (a->s6_addr32[0] == htonl(0xff0e0000) &&
            ((a->s6_addr32[1] | (a->s6_addr32[2] ^ htonl(0x0000ffff))) == 0UL));
}

// Reads the associated network device name for the given GID index from sysfs.
// Returns empty string if no network device is associated (e.g., overlay
// networks).
static inline std::string readGidNdev(const std::string& device_name,
                                      uint8_t port, int gid_index) {
    std::string sysfs_path = "/sys/class/infiniband/" + device_name +
                             "/ports/" + std::to_string(port) +
                             "/gid_attrs/ndevs/" + std::to_string(gid_index);
    std::ifstream file(sysfs_path);
    if (!file.is_open()) {
        return "";
    }

    std::string ndev;
    std::getline(file, ndev);
    return ndev;
}

// Check if the network device is an overlay network (e.g., flannel, calico,
// cni0)
static inline bool isOverlayNetwork(const std::string& ndev) {
    // Common overlay network device prefixes
    return ndev.find("flannel") == 0 || ndev.find("cni") == 0 ||
           ndev.find("calico") == 0 || ndev.find("vxlan") == 0 ||
           ndev.find("docker") == 0 || ndev == "tunl0";
}

// Check if an IPv4 address is in overlay network range
static inline bool isOverlayIPv4(const struct in6_addr* addr) {
    if (!ipv6_addr_v4mapped(addr)) return false;

    // Extract IPv4 address from IPv6-mapped format
    uint32_t ipv4 = ntohl(addr->s6_addr32[3]);
    uint8_t octet1 = (ipv4 >> 24) & 0xFF;
    uint8_t octet2 = (ipv4 >> 16) & 0xFF;

    // Common overlay network ranges:
    // 10.0.0.0/8 (flannel, etc.)
    // 172.16.0.0/12 (Docker default)
    // 100.64.0.0/10 (Calico default)
    if (octet1 == 10) return true;  // 10.0.0.0/8
    if (octet1 == 172 && octet2 >= 16 && octet2 <= 31)
        return true;  // 172.16.0.0/12
    if (octet1 == 100 && octet2 >= 64 && octet2 <= 127)
        return true;  // 100.64.0.0/10

    return false;
}

enum class GidNetworkState {
    GID_NOT_FOUND,             // No GID found
    GID_WITH_NETWORK,          // RoCEv2/IB with network device, not overlay
    GID_WITH_NETWORK_OVERLAY,  // RoCEv2/IB with network device, but overlay
    GID_WITHOUT_NETWORK,       // RoCEv2/IB without network device
    GID_FALLBACK_NONZERO       // First non-zero GID (any type)
};

static inline const char* gidTypeToString(uint32_t gid_type) {
    switch (gid_type) {
        case IBV_GID_TYPE_IB:
            return "IB";
        case IBV_GID_TYPE_ROCE_V1:
            return "RoCE v1";
        case IBV_GID_TYPE_ROCE_V2:
            return "RoCE v2";
        default:
            return "Unknown";
    }
}

static inline std::string gidBytesToString(const uint8_t* raw) {
    char buf[16] = {0};
    std::string gid_str;
    const static size_t kGidLength = 16;
    for (size_t i = 0; i < kGidLength; ++i) {
        sprintf(buf, "%02x", raw[i]);
        gid_str += i == 0 ? buf : std::string(":") + buf;
    }
    return gid_str;
}

// Finds the best GID index for RDMA communication.
// Priority:
// 1) RoCEv2/IB + network device + non-overlay
// 2) RoCEv2/IB + network device (overlay)
// 3) RoCEv2/IB + no network device
// 4) first non-zero GID (any type)
static inline GidNetworkState getBestGidIndex(const std::string& device_name,
                                              const IbvSymbols& verbs,
                                              struct ibv_context* context,
                                              ibv_port_attr& port_attr,
                                              uint8_t port, int& gid_index) {
    gid_index = -1;
    int i;
    struct ibv_gid_entry gid_entry;
    int overlay_index = -1;        // priority-2 candidate
    int no_net_index = -1;         // priority-3 candidate
    int first_nonzero_index = -1;  // priority-4 candidate
    GidNetworkState state = GidNetworkState::GID_NOT_FOUND;

    VLOG(1) << "Scanning " << port_attr.gid_tbl_len << " GID entries for "
            << device_name << " port " << (int)port;

    for (i = 0; i < port_attr.gid_tbl_len; i++) {
        if (QueryGidEx(verbs, context, port, i, &gid_entry)) {
            continue;  // Skip invalid GID entries
        }

        if (first_nonzero_index < 0 && !isNullGid(&gid_entry.gid)) {
            first_nonzero_index = i;
        }

        bool is_ipv4_mapped =
            ipv6_addr_v4mapped((struct in6_addr*)gid_entry.gid.raw);
        bool is_roce_v2 = gid_entry.gid_type == IBV_GID_TYPE_ROCE_V2;
        bool is_ib = gid_entry.gid_type == IBV_GID_TYPE_IB;

        if (!((is_ipv4_mapped && is_roce_v2) || is_ib)) {
            continue;  // Skip non-RoCEv2/IB GIDs
        }

        std::string ndev = readGidNdev(device_name, port, i);
        bool has_ndev = !ndev.empty();
        bool is_overlay_dev = isOverlayNetwork(ndev);
        bool is_overlay_ip = is_ipv4_mapped &&
                             isOverlayIPv4((struct in6_addr*)gid_entry.gid.raw);
        bool is_overlay = has_ndev && (is_overlay_dev || is_overlay_ip);

        VLOG(1) << "GID[" << i << "]: " << gidBytesToString(gid_entry.gid.raw)
                << " ndev=" << (has_ndev ? ndev : "<none>")
                << (is_overlay_dev || is_overlay_ip ? " (overlay)" : "");

        if (has_ndev && !is_overlay) {
            gid_index = i;
            state = GidNetworkState::GID_WITH_NETWORK;
            LOG(INFO) << "Selected GID[" << i << "] on " << device_name
                      << " with network device: " << ndev;
            return state;
        }

        if (has_ndev) {
            if (overlay_index < 0) {
                overlay_index = i;
            }
        } else if (no_net_index < 0) {
            no_net_index = i;
        }
    }

    // Apply priority order after scan: overlay -> no-net -> first non-zero.
    if (overlay_index >= 0) {
        gid_index = overlay_index;
        state = GidNetworkState::GID_WITH_NETWORK_OVERLAY;
        LOG(WARNING) << "No non-overlay network GID found on " << device_name
                     << ", using overlay GID[" << overlay_index << "]";
    } else if (no_net_index >= 0) {
        gid_index = no_net_index;
        state = GidNetworkState::GID_WITHOUT_NETWORK;
        LOG(WARNING) << "No network-attached GID found on " << device_name
                     << ", using non-network GID[" << no_net_index << "]";
    } else if (first_nonzero_index >= 0) {
        gid_index = first_nonzero_index;
        state = GidNetworkState::GID_FALLBACK_NONZERO;
        LOG(WARNING) << "No RoCEv2/IB candidate found on " << device_name
                     << ", using first non-zero GID[" << first_nonzero_index
                     << "]";
    }
    return state;
}

static inline const std::string statusToString(
    RdmaContext::DeviceStatus status) {
    switch (status) {
        case RdmaContext::DEVICE_UNINIT:
            return "DEVICE_UNINIT";
        case RdmaContext::DEVICE_ENABLED:
            return "DEVICE_ENABLED";
        case RdmaContext::DEVICE_DISABLED:
            return "DEVICE_DISABLED";
        case RdmaContext::DEVICE_PAUSED:
            return "DEVICE_PAUSED";
    }
    return "UNKNOWN";
}

RdmaContext::RdmaContext(RdmaTransport& transport)
    : transport_(transport),
      status_(DEVICE_UNINIT),
      verbs_(IbvLoader::Instance().sym()) {
    static std::once_flag g_once_flag;
    std::call_once(g_once_flag, [this]() { initForkCompatibility(verbs_); });
}

void RdmaContext::initForkCompatibility(const IbvSymbols& verbs) {
    // ibv_fork_init() returns its error code; errno is not set.
    const int ret = verbs.ibv_fork_init();
    if (ret)
        LOG(ERROR) << "ibv_fork_init failed: " << strerror(ret) << " (" << ret
                   << "); continuing without libibverbs fork protection";
}

RdmaContext::~RdmaContext() {
    if (disable())
        LOG(FATAL)
            << "Cannot destroy RDMA context with live endpoint resources";
}

int RdmaContext::construct(const std::string& device_name,
                           std::shared_ptr<RdmaParams> params) {
    if (status_ != DEVICE_UNINIT) {
        LOG(WARNING) << "RDMA context " << name() << " has been constructed";
        return 0;
    }
    device_name_ = device_name;
    params_ = params;
    endpoint_store_ = std::make_shared<SIEVEEndpointStore>(
        *this, params_->endpoint.endpoint_store_cap);
    status_ = DEVICE_DISABLED;
    return enable();
}

int RdmaContext::enable() {
    if (status_ == DEVICE_ENABLED || status_ == DEVICE_PAUSED) {
        LOG(WARNING) << "RDMA context " << name() << " has been enabled";
        return 0;
    }
    if (status_ != DEVICE_DISABLED) {
        LOG(ERROR) << "RDMA context " << name() << " cannot be enabled from "
                   << statusToString(status_);
        return -1;
    }
    if (openDevice(device_name_, params_->device.port)) {
        LOG(ERROR) << "Failed to open device [" << device_name_ << "] on port ["
                   << params_->device.port << "] with GID index ["
                   << params_->device.gid_index << "]";
        disable();
        return -1;
    }

    native_pd_ = verbs_.ibv_alloc_pd(native_context_);
    if (!native_pd_) {
        PLOG(ERROR) << "ibv_alloc_pd";
        disable();
        return -1;
    }

    event_fd_ = epoll_create1(0);
    if (event_fd_ < 0) {
        PLOG(ERROR) << "epoll_create1";
        disable();
        return -1;
    }

    if (joinNonblockingPollList(event_fd_, native_context_->async_fd)) {
        disable();
        return -1;
    }

    num_comp_channel_ = params_->device.num_comp_channels;
    comp_channel_.resize(num_comp_channel_, nullptr);

    for (size_t i = 0; i < num_comp_channel_; ++i) {
        comp_channel_[i] = verbs_.ibv_create_comp_channel(native_context_);
        if (!comp_channel_[i]) {
            PLOG(ERROR) << "ibv_create_comp_channel";
            disable();
            return -1;
        }

        if (joinNonblockingPollList(event_fd_, comp_channel_[i]->fd)) {
            disable();
            return -1;
        }
    }

    for (int i = 0; i < params_->device.num_cq_list; ++i) {
        auto cq = std::make_unique<RdmaCQ>();
        int ret = cq->construct(this, params_->device.max_cqe, i);
        if (ret) {
            disable();
            return ret;
        }
        cq_list_.push_back(cq.release());
    }

    // Create dedicated notification CQ
    notify_comp_channel_ = verbs_.ibv_create_comp_channel(native_context_);
    if (!notify_comp_channel_) {
        PLOG(WARNING) << "ibv_create_comp_channel for notifications on "
                      << device_name_ << ", polling the notification CQ";
    } else {
        const int flags = fcntl(notify_comp_channel_->fd, F_GETFL);
        if (flags < 0 ||
            fcntl(notify_comp_channel_->fd, F_SETFL, flags | O_NONBLOCK) < 0) {
            PLOG(WARNING) << "fcntl O_NONBLOCK on the notification channel of "
                          << device_name_ << ", polling the notification CQ";
            verbs_.ibv_destroy_comp_channel(notify_comp_channel_);
            notify_comp_channel_ = nullptr;
        }
    }
    const int notify_comp_vector =
        native_context_->num_comp_vectors == 0
            ? 0
            : params_->device.num_cq_list % native_context_->num_comp_vectors;
    notify_cq_ = new RdmaCQ();
    int notify_ret =
        notify_cq_->construct(this, params_->device.max_cqe,
                              notify_comp_channel_, notify_comp_vector);
    if (notify_ret) {
        LOG(ERROR) << "Failed to create notification CQ for " << device_name_;
        disable();
        return notify_ret;
    }

    // Check PCIe Relaxed Ordering support from config
    // Mode: 0 = disabled, 1 = enabled if supported, 2 = auto (default)
    auto mode =
        transport_.config()->get("transports/rdma/pci_relaxed_ordering", 1);
    if (mode != 0) {
        // Check if ibv_reg_mr_iova2 symbol is available (IBVERBS_1.8+)
        void* sym = dlsym(RTLD_DEFAULT, "ibv_reg_mr_iova2");
        if (sym) {
            relaxed_ordering_enabled_ = true;
            LOG(INFO) << "[RDMA] Relaxed ordering is supported and enabled for "
                      << device_name_;
        } else {
            if (mode == 1) {
                LOG(WARNING) << "[RDMA] Relaxed ordering requested but NOT "
                             << "supported (ibv_reg_mr_iova2 missing). "
                             << "Falling back to strict ordering.";
            }
            relaxed_ordering_enabled_ = false;
        }
    } else {
        LOG(INFO) << "[RDMA] Relaxed ordering disabled via config for "
                  << device_name_;
        relaxed_ordering_enabled_ = false;
    }

    ibv_port_attr port_attr;
    int ret = verbs_.ibv_query_port_default(native_context_,
                                            params_->device.port, &port_attr);
    if (ret) {
        PLOG(ERROR) << "Failed to query port " << params_->device.port << " on "
                    << device_name_;
        disable();
        return -1;
    }

    if (port_attr.state != IBV_PORT_ACTIVE) {
        status_ = DEVICE_PAUSED;
    } else {
        status_ = DEVICE_ENABLED;
    }

    if (params_->verbose) {
        LOG(INFO) << "Context " << device_name_ << " is enabled: "
                  << "LID " << lid_ << ", GID [" << gid_index_ << "] " << gid();
    }
    return 0;
}

int RdmaContext::disable() {
    if (!native_context_ && !native_pd_ && event_fd_ < 0 &&
        comp_channel_.empty() && cq_list_.empty() && !notify_cq_ &&
        !notify_comp_channel_) {
        LOG(WARNING) << "RDMA context " << name() << " has been deconstructed";
        return 0;
    }
    if (endpoint_store_ && endpoint_store_->clear()) {
        LOG(ERROR) << "Failed to destroy all endpoints for context " << name()
                   << "; preserving CQ, PD and device resources for retry";
        return -1;
    }

    cleanupResources();
    status_ = DEVICE_DISABLED;
    return 0;
}

void RdmaContext::cleanupResources() {
    {
        std::lock_guard<std::mutex> lock(mr_set_mutex_);
        for (auto& entry : mr_set_) {
            int ret = verbs_.ibv_dereg_mr(entry);
            if (ret) PLOG(ERROR) << "ibv_dereg_mr";
        }
        mr_set_.clear();
        dmabuf_mr_set_.clear();
        hugetlb_widened_ranges_.clear();
        host_mr_ranges_.clear();
        host_reg_inflight_.clear();
        hugetlb_widen_inflight_.clear();
    }
    for (auto& entry : cq_list_) {
        delete entry;
    }
    cq_list_.clear();

    // Destroy notification CQ
    if (notify_cq_) {
        delete notify_cq_;
        notify_cq_ = nullptr;
    }
    if (notify_comp_channel_) {
        if (verbs_.ibv_destroy_comp_channel(notify_comp_channel_))
            PLOG(ERROR) << "ibv_destroy_comp_channel";
        notify_comp_channel_ = nullptr;
    }

    if (event_fd_ >= 0) {
        if (close(event_fd_)) PLOG(ERROR) << "close";
        event_fd_ = -1;
    }

    for (auto& item : comp_channel_)
        if (item && verbs_.ibv_destroy_comp_channel(item))
            PLOG(ERROR) << "ibv_destroy_comp_channel";
    comp_channel_.clear();
    num_comp_channel_ = 0;

    if (native_pd_) {
        if (verbs_.ibv_dealloc_pd(native_pd_)) PLOG(ERROR) << "ibv_dealloc_pd";
        native_pd_ = nullptr;
    }

    if (native_context_) {
        if (verbs_.ibv_close_device(native_context_))
            PLOG(ERROR) << "ibv_close_device";
        native_context_ = nullptr;
    }
}

int RdmaContext::pause() {
    DeviceStatus expected = DEVICE_ENABLED;
    if (status_.compare_exchange_strong(expected, DEVICE_PAUSED,
                                        std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
        return 0;
    }
    // Pausing is idempotent. Other states (UNINIT/DISABLED) must not proceed
    // into hardware reprobe or metadata publication.
    return expected == DEVICE_PAUSED ? 0 : -1;
}

void RdmaContext::evictEndpoints() {
    if (endpoint_store_) endpoint_store_->evictAll();
}

int RdmaContext::resume() {
    if (status_.load(std::memory_order_acquire) != DEVICE_PAUSED) return -1;
    // Keep the context paused while old QPs are retired. Publishing ENABLED
    // first lets a concurrent bootstrap reuse an EP_READY endpoint from the
    // previous address generation.
    evictEndpoints();
    DeviceStatus expected = DEVICE_PAUSED;
    return status_.compare_exchange_strong(expected, DEVICE_ENABLED,
                                           std::memory_order_release,
                                           std::memory_order_relaxed)
               ? 0
               : -1;
}

std::optional<RdmaContext::HugeTlbRange> RdmaContext::enclosingHugeTlbRange(
    uintptr_t begin, uintptr_t end) {
    std::ifstream smaps("/proc/self/smaps");
    if (!smaps.is_open()) return std::nullopt;
    return findEnclosingHugeTlbRange(smaps, begin, end);
}

std::optional<RdmaContext::HugeTlbRange> RdmaContext::findEnclosingHugeTlbRange(
    std::istream& smaps, uintptr_t begin, uintptr_t end) {
    const long base_page_raw = sysconf(_SC_PAGESIZE);
    if (base_page_raw <= 0 || begin >= end) return std::nullopt;
    const size_t base_page = static_cast<size_t>(base_page_raw);
    std::string line;
    while (std::getline(smaps, line)) {
        unsigned long vma_begin = 0;
        unsigned long vma_end = 0;
        if (std::sscanf(line.c_str(), "%lx-%lx", &vma_begin, &vma_end) != 2)
            continue;
        if (begin < vma_begin || end > vma_end) continue;

        size_t page_size = 0;
        while (std::getline(smaps, line)) {
            unsigned long next_begin = 0;
            unsigned long next_end = 0;
            if (std::sscanf(line.c_str(), "%lx-%lx", &next_begin, &next_end) ==
                2)
                break;
            unsigned long kb = 0;
            if (std::sscanf(line.c_str(), "KernelPageSize: %lu kB", &kb) == 1 &&
                kb > 0) {
                page_size = static_cast<size_t>(kb) * 1024;
                break;
            }
        }
        if (page_size <= base_page) return std::nullopt;
        const uintptr_t mask = page_size - 1;
        const uintptr_t aligned_begin = begin & ~mask;
        if (end > std::numeric_limits<uintptr_t>::max() - mask)
            return std::nullopt;
        const uintptr_t aligned_end = (end + mask) & ~mask;
        if (aligned_begin < vma_begin || aligned_end > vma_end)
            return std::nullopt;
        if (aligned_begin == begin && aligned_end == end) return std::nullopt;
        return HugeTlbRange{aligned_begin, aligned_end};
    }
    return std::nullopt;
}

RdmaContext::MemReg RdmaContext::registerMemReg(
    void* addr, size_t length, int access, const DmabufExport* shared_export) {
    if (status_ == DEVICE_DISABLED || status_ == DEVICE_UNINIT) {
        LOG(FATAL) << "RDMA context " << name() << " not constructed";
        return nullptr;
    }

#ifdef USE_CUDA
    // Keep the existing NVIDIA peer-memory preference and explicit override.
    CUmemorytype memType;
    CUresult result = MOONCAKE_CUDA_SYMBOL(cuPointerGetAttribute)(
        &memType, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, (CUdeviceptr)addr);

    const bool cuda_device =
        result == CUDA_SUCCESS && memType == CU_MEMORYTYPE_DEVICE;
    auto register_cuda_mr = [&]() -> MemReg {
        // Get device ordinal and set primary context current, preserving the
        // caller thread's CUcontext on every exit path.
        unsigned int devOrd = 0;
        result = MOONCAKE_CUDA_SYMBOL(cuPointerGetAttribute)(
            &devOrd, CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL, (CUdeviceptr)addr);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to get CUDA device ordinal: " << result;
            return nullptr;
        }

        CUcontext caller_ctx = nullptr;
        result = MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&caller_ctx);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to get current CUDA context: " << result;
            return nullptr;
        }

        CUdevice cuDev;
        result = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&cuDev, devOrd);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to get CUDA device: " << result;
            return nullptr;
        }

        CUcontext cuCtx;
        result = MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRetain)(&cuCtx, cuDev);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to retain CUDA primary context: " << result;
            return nullptr;
        }

        auto restore_ctx = [&]() {
            CUresult set_rc = MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(caller_ctx);
            if (set_rc != CUDA_SUCCESS) {
                LOG(WARNING)
                    << "Failed to restore caller CUDA context: " << set_rc;
            }
            MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease)(cuDev);
        };

        result = MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(cuCtx);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to set CUDA context current: " << result;
            restore_ctx();
            return nullptr;
        }

        // Register GPU memory
        ibv_mr* entry =
            verbs_.ibv_reg_mr_default(native_pd_, addr, length, access);

        restore_ctx();

        if (!entry) {
            const void* end = static_cast<const char*>(addr) + length;
            PLOG(WARNING) << "Failed to register GPU memory from " << addr
                          << " to " << end << " in RDMA device "
                          << device_name_;
            return nullptr;
        }
        mr_set_mutex_.lock();
        mr_set_.insert(entry);
        mr_set_mutex_.unlock();
        return entry;
    };
    const bool has_shared_dmabuf = shared_export && shared_export->fd >= 0;
    bool peermem_attempted = false;
    if (cuda_device && !has_shared_dmabuf && useCudaPeerMemoryModule()) {
        peermem_attempted = true;
        if (MemReg entry = register_cuda_mr()) return entry;
        // When the caller passed an empty shared_export (multi-NIC batch
        // registration), return nullptr so it can coordinate one shared
        // DMA-BUF export across all NICs instead of exporting privately here.
        if (shared_export) return nullptr;
    }
#endif

    // Register exported device memory so the NIC DMAs to VRAM directly.
    // NotImplemented or InvalidArgument may describe ordinary host memory;
    // the memory-type check below prevents an MLU pointer from reaching
    // ibv_reg_mr if export is unavailable. Any other export failure, or a
    // failed ibv_reg_dmabuf_mr, leaves the buffer to the staging route.
    if (shared_export && shared_export->fd >= 0 && !supportsDmabuf())
        return nullptr;
    if (verbs_.ibv_reg_dmabuf_mr) {
        DmabufExport handle;
        Status s = Status::NotImplemented("No shared dma-buf export");
        if (shared_export) {
            handle = *shared_export;
            handle.close_fd = false;
            if (handle.fd >= 0) s = Status::OK();
        } else {
            s = exportDmabuf(addr, length, handle);
        }
        DmabufExportGuard export_guard{handle};
        if (s.ok()) {
            ibv_mr* entry = verbs_.ibv_reg_dmabuf_mr(
                native_pd_, handle.offset, length,
                reinterpret_cast<uint64_t>(addr), handle.fd, access);
            // The MR takes its own reference to the dma-buf. Shared exports
            // and Level Zero descriptors are borrowed; only a private,
            // caller-owned export is closed by this guard.
            if (!entry) {
                const void* end = static_cast<const char*>(addr) + length;
                PLOG(ERROR)
                    << "Failed to register dma-buf device memory from " << addr
                    << " to " << end << " in RDMA device " << device_name_;
                return nullptr;
            }
            mr_set_mutex_.lock();
            mr_set_.insert(entry);
            dmabuf_mr_set_.insert(entry);
            mr_set_mutex_.unlock();
            return entry;
        }
        if (!s.IsNotImplemented() && !s.IsInvalidArgument()) {
            LOG(ERROR) << "dma-buf export failed for device memory at " << addr
                       << " (" << length << " bytes): " << s.message();
            return nullptr;
        }
    }

#ifdef USE_CUDA
    // No DMA-BUF registration was available for this buffer. Only now
    // consider the additional PPU peer-memory provider.
    if (cuda_device && !peermem_attempted &&
        useCudaPeerMemoryModule(/*dmabuf_unavailable=*/true))
        return register_cuda_mr();
#endif

    // Device memory without peer-memory must not reach the plain host MR path
    // when dma-buf verbs or export are unavailable. The engine may still use a
    // separate host stage buffer.
    const auto memory_type = Platform::getLoader().getMemoryType(addr);
    if (memory_type == MTYPE_MLU || memory_type == MTYPE_CUDA ||
        memory_type == MTYPE_TPU)
        return nullptr;

    // Standard CPU memory registration. ibv_fork_init() makes ibv_reg_mr()
    // run MADV_DONTFORK over the registered range; a HugeTLB VMA cannot be
    // split inside a huge page, so a sub-view fails with EINVAL. Retry once
    // with the enclosing huge pages, like the classic RDMA transport, while
    // the published descriptor keeps the caller's range.
    //
    // A widened MR covers whole huge pages, and ibv_dereg_mr() restores fork
    // state over the full MR range. Overlapping another live HugeTLB MR would
    // therefore make the still-registered range fork-visible. Reject overlap
    // with live widened ranges and with plain host or widened registrations in
    // flight, so a batch registering two views of one huge page concurrently
    // admits at most one.
    const uintptr_t begin = reinterpret_cast<uintptr_t>(addr);
    const bool has_range =
        length > 0 && begin <= std::numeric_limits<uintptr_t>::max() - length;
    const uintptr_t end = has_range ? begin + length : 0;
    auto overlaps = [](uintptr_t a_begin, uintptr_t a_end, uintptr_t b_begin,
                       uintptr_t b_end) {
        return a_begin < b_end && b_begin < a_end;
    };
    auto overlapsWidenedLocked = [&](uintptr_t range_begin,
                                     uintptr_t range_end) {
        auto next = hugetlb_widened_ranges_.upper_bound(range_begin);
        if (next != hugetlb_widened_ranges_.end() && next->first < range_end)
            return true;
        if (next != hugetlb_widened_ranges_.begin()) {
            auto prev = std::prev(next);
            if (prev->second > range_begin) return true;
        }
        return false;
    };
    auto overlapsInflightLocked =
        [&](const std::vector<std::pair<uintptr_t, uintptr_t>>& ranges,
            uintptr_t range_begin, uintptr_t range_end) {
            for (const auto& range : ranges) {
                if (overlaps(range.first, range.second, range_begin, range_end))
                    return true;
            }
            return false;
        };
    auto removeInflightLocked =
        [](std::vector<std::pair<uintptr_t, uintptr_t>>& ranges,
           uintptr_t range_begin, uintptr_t range_end) {
            auto it = std::find(ranges.begin(), ranges.end(),
                                std::make_pair(range_begin, range_end));
            if (it != ranges.end()) ranges.erase(it);
        };

    if (has_range) {
        std::lock_guard<std::mutex> lock(mr_set_mutex_);
        if (overlapsWidenedLocked(begin, end) ||
            overlapsInflightLocked(hugetlb_widen_inflight_, begin, end)) {
            LOG(ERROR)
                << "HugeTLB registration at " << addr << " (" << length
                << " bytes) overlaps a live HugeTLB registration. A "
                   "HugeTLB-backed mapping can be registered only once; "
                   "register the mapping itself or unregister the earlier "
                   "registration first.";
            errno = EINVAL;
            return nullptr;
        }
        host_reg_inflight_.emplace_back(begin, end);
    }

    errno = 0;
    ibv_mr* entry = verbs_.ibv_reg_mr_default(native_pd_, addr, length, access);
    int reg_errno = errno;
    {
        std::lock_guard<std::mutex> lock(mr_set_mutex_);
        if (has_range) removeInflightLocked(host_reg_inflight_, begin, end);
        if (entry) {
            mr_set_.insert(entry);
            if (has_range) host_mr_ranges_[entry] = {begin, end};
        }
    }
    if (!entry && reg_errno == EINVAL && has_range) {
        auto widened = huge_tlb_range_detector_
                           ? huge_tlb_range_detector_(begin, end)
                           : enclosingHugeTlbRange(begin, end);
        if (widened && widened->begin < widened->end &&
            (widened->begin != begin || widened->end != end)) {
            const uintptr_t wide_begin = widened->begin;
            const uintptr_t wide_end = widened->end;
            bool conflict = false;
            {
                std::lock_guard<std::mutex> lock(mr_set_mutex_);
                conflict = overlapsWidenedLocked(wide_begin, wide_end) ||
                           overlapsInflightLocked(hugetlb_widen_inflight_,
                                                  wide_begin, wide_end) ||
                           overlapsInflightLocked(host_reg_inflight_,
                                                  wide_begin, wide_end);
                if (!conflict) {
                    for (const auto& host_mr : host_mr_ranges_) {
                        if (overlaps(host_mr.second.first,
                                     host_mr.second.second, wide_begin,
                                     wide_end)) {
                            conflict = true;
                            break;
                        }
                    }
                }
                if (!conflict)
                    hugetlb_widen_inflight_.emplace_back(wide_begin, wide_end);
            }
            if (conflict) {
                LOG(ERROR)
                    << "HugeTLB registration at " << addr << " (" << length
                    << " bytes) widens to ["
                    << reinterpret_cast<void*>(wide_begin) << ", "
                    << reinterpret_cast<void*>(wide_end)
                    << "), which overlaps a live HugeTLB registration. A "
                       "HugeTLB-backed mapping can be registered only once; "
                       "register the mapping itself or unregister the earlier "
                       "registration first.";
                errno = reg_errno;
                return nullptr;
            }
            VLOG(1) << "Widening HugeTLB memory registration from " << addr
                    << " (" << length << " bytes) to ["
                    << reinterpret_cast<void*>(wide_begin) << ", "
                    << reinterpret_cast<void*>(wide_end) << ")";
            errno = 0;
            entry = verbs_.ibv_reg_mr_default(
                native_pd_, reinterpret_cast<void*>(wide_begin),
                wide_end - wide_begin, access);
            reg_errno = errno;
            std::lock_guard<std::mutex> lock(mr_set_mutex_);
            removeInflightLocked(hugetlb_widen_inflight_, wide_begin, wide_end);
            if (entry) {
                mr_set_.insert(entry);
                hugetlb_widened_ranges_.emplace(wide_begin, wide_end);
                host_mr_ranges_[entry] = {wide_begin, wide_end};
            }
        }
    }
    if (!entry) {
        errno = reg_errno;
        const void* addr_end = static_cast<const char*>(addr) + length;
        PLOG(ERROR) << "Failed to register memory from " << addr << " to "
                    << addr_end << " in RDMA device " << device_name_;
        return nullptr;
    }
    return entry;
}

int RdmaContext::warmupMrRegistration(void* addr, size_t length) {
    if (status_ == DEVICE_DISABLED || status_ == DEVICE_UNINIT) {
        LOG(FATAL) << "RDMA context " << name() << " not constructed";
        return -1;
    }
    int access_flags = IBV_ACCESS_LOCAL_WRITE;
    if (relaxed_ordering_enabled_) access_flags |= IBV_ACCESS_RELAXED_ORDERING;
    ibv_mr* entry =
        verbs_.ibv_reg_mr_default(native_pd_, addr, length, access_flags);
    if (!entry) {
        PLOG(WARNING) << "ibv_reg_mr warm-up failed on " << device_name_
                      << " for [" << addr << ", " << length << " bytes]";
        return -1;
    }

    int deregister_rc = verbs_.ibv_dereg_mr(entry);
    if (deregister_rc != 0) {
        LOG(WARNING) << "Failed to deregister warm-up MR (rc=" << deregister_rc
                     << "), may cause resource leak";
        return -1;
    }
    return 0;
}

int RdmaContext::unregisterMemReg(MemReg id) {
    if (status_ == DEVICE_DISABLED || status_ == DEVICE_UNINIT) {
        LOG(FATAL) << "RDMA context " << name() << " not constructed";
        return -1;
    }
    auto entry = (ibv_mr*)id;
    // Cache addr/length before ibv_dereg_mr: entry is freed by dereg_mr, so
    // reading entry->addr/entry->length afterwards is a use-after-free.
    void* region_addr = entry->addr;
    size_t region_length = entry->length;
    const uintptr_t region_begin = reinterpret_cast<uintptr_t>(region_addr);
    const bool region_in_range =
        region_length > 0 &&
        region_begin <= std::numeric_limits<uintptr_t>::max() - region_length;
    bool widened_entry = false;
    bool host_entry = false;
    mr_set_mutex_.lock();
    mr_set_.erase(entry);
    const bool is_dmabuf = dmabuf_mr_set_.erase(entry) != 0;
    if (!is_dmabuf) {
        host_entry = host_mr_ranges_.count(entry) != 0;
        if (region_in_range) {
            auto it = hugetlb_widened_ranges_.find(region_begin);
            widened_entry = it != hugetlb_widened_ranges_.end() &&
                            it->second == region_begin + region_length;
        }
    }
    mr_set_mutex_.unlock();

    if (verbs_.ibv_dereg_mr(entry)) {
        const void* end = static_cast<const char*>(region_addr) + region_length;
        LOG(ERROR) << "Failed to unregister memory from " << region_addr
                   << " to " << end << " in RDMA device " << device_name_;
        return -1;
    }
    if (host_entry || widened_entry) {
        // Keep the range blocked until deregistration actually succeeds: a
        // failed ibv_dereg_mr leaves the MR live.
        mr_set_mutex_.lock();
        if (host_entry) host_mr_ranges_.erase(entry);
        if (widened_entry) {
            auto it = hugetlb_widened_ranges_.find(region_begin);
            if (it != hugetlb_widened_ranges_.end() &&
                it->second == region_begin + region_length) {
                hugetlb_widened_ranges_.erase(it);
            }
        }
        mr_set_mutex_.unlock();
    }
    // dma-buf MRs pin no host pages: rdma-core stores the dma-buf offset in
    // `addr`, not a host VMA, so there is no fork state to restore.
    if (is_dmabuf) return 0;
    // No MADV_DOFORK here (reverted #3660): ibv_dereg_mr() already restores the
    // fork state of a plain host MR through ibv_dofork_range(), and the extra
    // call only failed with EINVAL/ENOMEM on dma-buf and device ranges.

    return 0;
}

RdmaAddressSnapshot RdmaContext::address() const {
    std::lock_guard<std::mutex> guard(address_mutex_);
    return {lid_, gidBytesToString(gid_.raw), gid_index_};
}

RdmaAddressRefreshResult RdmaContext::refreshAddress(
    RdmaAddressSnapshot* previous, RdmaAddressSnapshot* current) {
    std::lock_guard<std::mutex> refresh_guard(address_refresh_mutex_);
    const auto old_address = address();
    if (previous) *previous = old_address;
    if (!native_context_ || !params_) return RdmaAddressRefreshResult::FAILED;

    ibv_port_attr port_attr{};
    const uint8_t port = params_->device.port;
    if (verbs_.ibv_query_port_default(native_context_, port, &port_attr)) {
        PLOG(WARNING) << "Failed to refresh RDMA address on " << device_name_
                      << "/" << static_cast<int>(port);
        return RdmaAddressRefreshResult::FAILED;
    }
    if (port_attr.state != IBV_PORT_ACTIVE) {
        LOG(WARNING) << "Cannot refresh RDMA address on " << device_name_ << "/"
                     << static_cast<int>(port) << " while port state is "
                     << port_attr.state;
        return RdmaAddressRefreshResult::FAILED;
    }

    int next_gid_index = params_->device.gid_index;
    if (next_gid_index < 0) {
        if (getBestGidIndex(device_name_, verbs_, native_context_, port_attr,
                            port,
                            next_gid_index) == GidNetworkState::GID_NOT_FOUND) {
            LOG(WARNING) << "No suitable GID found while refreshing "
                         << device_name_ << "/" << static_cast<int>(port);
            return RdmaAddressRefreshResult::FAILED;
        }
    }
    if (next_gid_index < 0 || next_gid_index >= port_attr.gid_tbl_len) {
        LOG(WARNING) << "Refreshed GID index " << next_gid_index
                     << " is out of range [0, " << port_attr.gid_tbl_len
                     << ") for " << device_name_;
        return RdmaAddressRefreshResult::FAILED;
    }

    ibv_gid next_gid{};
    if (verbs_.ibv_query_gid(native_context_, port, next_gid_index,
                             &next_gid)) {
        PLOG(WARNING) << "Failed to refresh GID " << next_gid_index << " on "
                      << device_name_ << "/" << static_cast<int>(port);
        return RdmaAddressRefreshResult::FAILED;
    }
    if (isNullGid(&next_gid)) {
        LOG(WARNING) << "Refreshed GID " << next_gid_index << " on "
                     << device_name_ << "/" << static_cast<int>(port)
                     << " is empty";
        return RdmaAddressRefreshResult::FAILED;
    }

#ifdef USE_SHCA
    const uint32_t next_lid = u17_to_32(port_attr.lid);
#else
    const uint32_t next_lid = port_attr.lid;
#endif
    RdmaAddressSnapshot next_address{next_lid, gidBytesToString(next_gid.raw),
                                     next_gid_index};
    if (current) *current = next_address;
    const bool changed = next_address.lid != old_address.lid ||
                         next_address.gid != old_address.gid ||
                         next_address.gid_index != old_address.gid_index;

    // Publish even when the address is unchanged: a context whose port was
    // down during setupLocalSegment() was omitted and must be inserted when
    // it recovers.
    auto status = transport_.refreshLocalDeviceDesc(
        device_name_, next_address.lid, next_address.gid);
    if (!status.ok()) {
        LOG(ERROR) << "Failed to publish refreshed RDMA address for "
                   << device_name_ << ": " << status.ToString();
        return RdmaAddressRefreshResult::FAILED;
    }

    if (!changed) return RdmaAddressRefreshResult::UNCHANGED;

    {
        std::lock_guard<std::mutex> guard(address_mutex_);
        lid_ = next_address.lid;
        gid_ = next_gid;
        gid_index_ = next_address.gid_index;
    }
    return RdmaAddressRefreshResult::CHANGED;
}

int RdmaContext::notifyEventFd() const {
    return notify_comp_channel_ ? notify_comp_channel_->fd : -1;
}

bool RdmaContext::armNotifyCq() {
    if (!notify_cq_ || !notify_comp_channel_) return false;
    const int ret = ibv_req_notify_cq(notify_cq_->cq(), 0);
    if (ret) {
        LOG(WARNING) << "ibv_req_notify_cq on the notification CQ of "
                     << device_name_ << ": " << strerror(ret);
        return false;
    }
    return true;
}

void RdmaContext::consumeNotifyEvents() {
    if (!notify_comp_channel_) return;
    ibv_cq* cq = nullptr;
    void* cq_context = nullptr;
    while (verbs_.ibv_get_cq_event(notify_comp_channel_, &cq, &cq_context) == 0)
        verbs_.ibv_ack_cq_events(cq, 1);
}

RdmaCQ* RdmaContext::cq(int index) {
    // params_ is null until construct(): an inert context has no CQs.
    if (!params_ || index < 0 || index >= params_->device.num_cq_list ||
        index >= static_cast<int>(cq_list_.size()))
        return nullptr;
    return cq_list_[index];
}

int RdmaContext::openDevice(const std::string& device_name, uint8_t port) {
    int num_devices = 0;
    struct ibv_device** devices = verbs_.ibv_get_device_list(&num_devices);
    if (!devices) {
        PLOG(ERROR) << "ibv_get_device_list";
        return -1;
    }
    if (num_devices <= 0) {
        LOG(WARNING) << "No RDMA devices found, check your device installation";
        verbs_.ibv_free_device_list(devices);
        return -1;
    }

    struct ibv_device* matched_device = nullptr;
    for (int i = 0; i < num_devices; ++i) {
        if (device_name == verbs_.ibv_get_device_name(devices[i])) {
            matched_device = devices[i];
            break;
        }
    }
    if (!matched_device) {
        verbs_.ibv_free_device_list(devices);
        LOG(ERROR) << "No matched device found in this server: " << device_name;
        return -1;
    }

    IbvContextPtr context(verbs_.ibv_open_device(matched_device),
                          IbvContextDeleter{&verbs_});
    verbs_.ibv_free_device_list(devices);
    if (!context) {
        PLOG(ERROR) << "ibv_open_device";
        return -1;
    }

    ibv_device_attr device_attr;
    int ret = verbs_.ibv_query_device(context.get(), &device_attr);
    if (ret) {
        PLOG(WARNING) << "ibv_query_device";
        return -1;
    }

    if (port == 0 || port > device_attr.phys_port_cnt) {
        LOG(WARNING) << "Device " << device_name << " port "
                     << static_cast<int>(port) << " is out of range (1-"
                     << static_cast<int>(device_attr.phys_port_cnt) << ")";
        return -1;
    }

    ibv_port_attr port_attr;
    ret = verbs_.ibv_query_port_default(context.get(), port, &port_attr);
    if (ret) {
        PLOG(ERROR) << "Failed to query port " << static_cast<int>(port)
                    << " on " << device_name;
        return -1;
    }

    supports_rdma_atomic_ = device_attr.atomic_cap != IBV_ATOMIC_NONE;
    max_qp_rd_atom_ = device_attr.max_qp_rd_atom;
    max_qp_init_rd_atom_ = device_attr.max_qp_init_rd_atom;
    if (!supports_rdma_atomic_) {
        LOG(INFO) << "RNIC " << device_name
                  << " reports no RDMA atomic; data QPs will not request "
                     "IBV_ACCESS_REMOTE_ATOMIC";
    }
    if (max_qp_rd_atom_ < kIdealRdAtomicDepth ||
        max_qp_init_rd_atom_ < kIdealRdAtomicDepth) {
        LOG(WARNING) << "Device " << device_name
                     << " advertises a reduced RD-atomic depth: max_qp_rd_atom="
                     << max_qp_rd_atom_
                     << ", max_qp_init_rd_atom=" << max_qp_init_rd_atom_
                     << "; configured QP depths above this limit will be "
                        "clamped";
    }

    MIN(params_->device.max_cqe, device_attr.max_cqe);
    if (params_->device.num_cq_list + 1 > device_attr.max_cq) {
        LOG(ERROR) << "Device " << device_name << " supports at most "
                   << device_attr.max_cq << " CQs, but RDMA num_lanes requires "
                   << params_->device.num_cq_list
                   << " data CQs plus 1 notification CQ";
        return -1;
    }
    MIN(params_->endpoint.path_mtu, port_attr.active_mtu);
    MIN(params_->endpoint.max_sge, device_attr.max_sge);
    MIN(params_->endpoint.max_qp_wr, device_attr.max_qp_wr);

    if (params_->verbose) {
        for (int i = 0; i < port_attr.gid_tbl_len; i++) {
            struct ibv_gid_entry entry;
            if (QueryGidEx(verbs_, context.get(), port, i, &entry)) {
                PLOG(WARNING)
                    << "Scan: Unable to query GID " << i << " on device "
                    << device_name << " port " << port;
                continue;
            }
            LOG(INFO) << "RDMA device " << device_name << " port " << (int)port
                      << " GID[" << i
                      << "]: " << gidBytesToString(entry.gid.raw)
                      << ", type=" << gidTypeToString(entry.gid_type);
        }
    }

    const int gid_tbl_len = static_cast<int>(port_attr.gid_tbl_len);
    gid_index_ = params_->device.gid_index;

    if (gid_index_ < 0) {
        // Auto-select GID
        int found_gid_index = -1;
        GidNetworkState gid_state =
            getBestGidIndex(device_name, verbs_, context.get(), port_attr, port,
                            found_gid_index);
        if (gid_state == GidNetworkState::GID_NOT_FOUND) {
            LOG(ERROR) << "No valid GID found for device " << device_name
                       << " port " << static_cast<int>(port);
            return -1;
        }
        gid_index_ = found_gid_index;
        if (gid_index_ < 0 || gid_index_ >= gid_tbl_len) {
            LOG(ERROR) << "Auto-selected GID index " << gid_index_
                       << " out of range [0, " << gid_tbl_len << ") for "
                       << device_name;
            return -1;
        }
    } else {
        // User-specified GID
        if (gid_index_ >= gid_tbl_len) {
            LOG(ERROR) << "Configured GID index " << gid_index_
                       << " out of range [0, " << gid_tbl_len << ") for "
                       << device_name;
            return -1;
        }
        // Validate user-specified GID
        std::string ndev = readGidNdev(device_name, port, gid_index_);
        struct ibv_gid_entry user_gid_entry;
        bool has_issues = false;
        std::string issues;

        if (ndev.empty()) {
            issues += "no network device; ";
            has_issues = true;
        } else if (isOverlayNetwork(ndev)) {
            issues += "overlay device (" + ndev + "); ";
            has_issues = true;
        }

        if (QueryGidEx(verbs_, context.get(), port, gid_index_,
                       &user_gid_entry) == 0) {
            bool is_ipv4 =
                ipv6_addr_v4mapped((struct in6_addr*)user_gid_entry.gid.raw);
            bool is_roce_v2 = user_gid_entry.gid_type == IBV_GID_TYPE_ROCE_V2;
            bool is_ib = user_gid_entry.gid_type == IBV_GID_TYPE_IB;
            if (!((is_ipv4 && is_roce_v2) || is_ib)) {
                issues += std::string("non-optimal type (") +
                          gidTypeToString(user_gid_entry.gid_type) + "); ";
                has_issues = true;
            }
            if (is_ipv4 &&
                isOverlayIPv4((struct in6_addr*)user_gid_entry.gid.raw)) {
                issues += "overlay IP range; ";
                has_issues = true;
            }
        }

        if (has_issues) {
            LOG(WARNING) << "User-specified GID[" << gid_index_ << "] on "
                         << device_name << ": " << issues;
        } else {
            LOG(INFO) << "Using configured GID[" << gid_index_ << "] on "
                      << device_name << " (ndev=" << ndev << ")";
        }
    }

    ret = verbs_.ibv_query_gid(context.get(), port, gid_index_, &gid_);
    if (ret) {
        PLOG(ERROR) << "Unable to query GID " << gid_index_ << " on device "
                    << device_name << " port " << static_cast<int>(port);
        return -1;
    }

    if (isNullGid(&gid_)) {
        PLOG(ERROR) << "Uninitialized GID " << gid_index_ << " on "
                    << device_name << "/" << static_cast<int>(port);
        return -1;
    }

    if (!params_->verbose) {
        LOG(INFO) << "Resolved GID index " << gid_index_ << " for device "
                  << device_name << ": " << gidBytesToString(gid_.raw);
    }

    native_context_ = context.release();
#ifdef USE_SHCA
    lid_ = u17_to_32(port_attr.lid);
#else
    lid_ = port_attr.lid;
#endif
    recordPortSpeed(port_attr);
    queryEffectiveSpeed();
    return 0;
}

void RdmaContext::recordPortSpeed(const ibv_port_attr& port_attr) {
    int speed = port_attr.active_speed;
#ifdef HAVE_IBV_ACTIVE_SPEED_EX
    // XDR (encoding 256) overflows the uint8_t field above, which then
    // reads 0; the extended field carries it on rdma-core builds that have
    // one.
    if (port_attr.active_speed_ex) speed = port_attr.active_speed_ex;
#endif
    active_speed_.store(speed, std::memory_order_relaxed);
    active_width_.store(port_attr.active_width, std::memory_order_relaxed);
}

int RdmaContext::refreshPortAttributes() {
    if (!native_context_) return -1;
    ibv_port_attr port_attr;
    if (verbs_.ibv_query_port_default(native_context_, params_->device.port,
                                      &port_attr)) {
        PLOG(WARNING) << "Failed to re-query port "
                      << static_cast<int>(params_->device.port) << " on "
                      << device_name_;
        return -1;
    }
    recordPortSpeed(port_attr);
    queryEffectiveSpeed();
    return 0;
}

int RdmaContext::queryPortState(ibv_port_state* state) const {
    if (!state || !native_context_ || !params_) return -1;
    ibv_port_attr port_attr;
    if (verbs_.ibv_query_port_default(native_context_, params_->device.port,
                                      &port_attr)) {
        PLOG(WARNING) << "Failed to query state of port "
                      << static_cast<int>(params_->device.port) << " on "
                      << device_name_;
        return -1;
    }
    // No recordPortSpeed() here on purpose -- see the header.
    *state = port_attr.state;
    return 0;
}

void RdmaContext::queryEffectiveSpeed() {
    if (!native_context_ || !verbs_.ibv_query_port_speed) {
        effective_speed_mbps_.store(0, std::memory_order_relaxed);
        return;
    }
    uint64_t speed = 0;
    int rc = verbs_.ibv_query_port_speed(native_context_, params_->device.port,
                                         &speed);
    if (rc != 0) {
        // Keep the last known value: on a degraded LAG, dropping to the
        // encoded rate would overstate the port until the next successful
        // query. Log once per failure episode, not per query.
        effective_speed_query_failures_.fetch_add(1, std::memory_order_relaxed);
        if (!effective_speed_query_failing_.exchange(
                true, std::memory_order_relaxed)) {
            LOG(WARNING) << "ibv_query_port_speed failed on " << device_name_
                         << " (rc " << rc << "), keeping "
                         << effective_speed_mbps_.load(
                                std::memory_order_relaxed)
                         << " Mb/s ("
                         << effective_speed_query_failures_.load(
                                std::memory_order_relaxed)
                         << " failures so far)";
        }
        return;
    }
    if (effective_speed_query_failing_.exchange(false,
                                                std::memory_order_relaxed)) {
        LOG(INFO) << "ibv_query_port_speed recovered on " << device_name_;
    }
    // The verb reports 100 Mb/s units; store plain Mb/s.
    effective_speed_mbps_.store(speed * 100, std::memory_order_relaxed);
}

double RdmaContext::linkSpeedGbps() const {
    return ibPortSpeedGbps(
        effective_speed_mbps_.load(std::memory_order_relaxed),
        active_speed_.load(std::memory_order_relaxed),
        active_width_.load(std::memory_order_relaxed));
}
}  // namespace tent
}  // namespace mooncake
