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

#include "transport/rdma_transport/rdma_context.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <unistd.h>
#ifdef USE_CUDA
#include <dlfcn.h>
#include <infiniband/mlx5dv.h>
#endif
#ifdef USE_SHCA
#include <infiniband/shca_17b_types.h>
#endif

#include <atomic>
#include <cassert>
#include <exception>
#include <fstream>
#include <functional>
#include <memory>
#include <thread>

#include "config.h"
#include "cuda_alike.h"
#include "hip_device_guard.h"
#if defined(USE_HIP_DMABUF) || defined(USE_HYGON_DMABUF)
#include <sys/utsname.h>

#include <vector>

#include <hsa/hsa.h>
#include <hsa/hsa_ext_amd.h>
#endif
#include "transport/rdma_transport/data_direct_topology.h"
#include "transport/rdma_transport/endpoint_store.h"
#include "transport/rdma_transport/rdma_gid_probe.h"
#include "transport/rdma_transport/rdma_endpoint.h"
#include "transport/rdma_transport/rdma_dc_context.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_transport/worker_pool.h"
#include "transport/transport.h"

#if defined(USE_MACA)
// MACA 3.8.2 exports this extension although its public header omits it.
extern "C" mcError_t mcMemGetHandleForAddressRangeExt(void *handle, void *dptr,
                                                      size_t size,
                                                      int handle_type,
                                                      unsigned long long flags,
                                                      size_t *offset);
#endif

namespace mooncake {
static int isNullGid(union ibv_gid *gid) {
    for (int i = 0; i < 16; ++i) {
        if (gid->raw[i] != 0) return 0;
    }
    return 1;
}

namespace {
#ifdef USE_CUDA
#if CUDA_VERSION < 12080
#define CU_MEM_RANGE_FLAG_DMA_BUF_MAPPING_TYPE_PCIE 0x1
#endif
#ifndef MLX5DV_REG_DMABUF_ACCESS_DATA_DIRECT
#define MLX5DV_REG_DMABUF_ACCESS_DATA_DIRECT (1 << 0)
#endif
using Mlx5RegDmabufMr = ibv_mr *(*)(ibv_pd *, uint64_t, size_t, uint64_t, int,
                                    int, int);

static Mlx5RegDmabufMr dataDirectRegMr() {
    static const Mlx5RegDmabufMr reg_mr = []() -> Mlx5RegDmabufMr {
        dlerror();
        void *handle = dlopen("libmlx5.so.1", RTLD_NOW | RTLD_LOCAL);
        if (!handle) {
            LOG(ERROR) << "MC_RDMA_DATA_DIRECT cannot load libmlx5: "
                       << dlerror();
            return nullptr;
        }
        void *symbol = dlvsym(handle, "mlx5dv_reg_dmabuf_mr", "MLX5_1.25");
        if (!symbol) {
            const char *error = dlerror();
            LOG(ERROR) << "MC_RDMA_DATA_DIRECT requires "
                          "mlx5dv_reg_dmabuf_mr@MLX5_1.25 in libmlx5"
                       << (error ? std::string(": ") + error : "");
            dlclose(handle);
        }
        return reinterpret_cast<Mlx5RegDmabufMr>(symbol);
    }();
    return reg_mr;
}
#endif

bool containsAddress(const MemoryRegionMeta &region, uintptr_t addr) {
    const auto region_start = reinterpret_cast<uintptr_t>(region.addr);
    const auto region_length = static_cast<uintptr_t>(region.length);
    return region_start <= addr && addr - region_start < region_length;
}

#if defined(USE_HIP_DMABUF)
// Returns true when the kernel has CONFIG_PCI_P2PDMA and
// CONFIG_DMABUF_MOVE_NOTIFY enabled, which are required for ibv_reg_dmabuf_mr
// to produce working RDMA transfers (not just successful registration).
// Result is cached after the first call.
bool isKernelDmabufSupported() {
    static const bool supported = []() {
        if (const char *env = std::getenv("MOONCAKE_DISABLE_HIP_DMABUF")) {
            if (std::string(env) != "0") {
                LOG(INFO)
                    << "HIP dmabuf disabled via MOONCAKE_DISABLE_HIP_DMABUF";
                return false;
            }
        }
        struct utsname uts{};
        std::string release;
        if (uname(&uts) == 0) release = uts.release;

        const char *needles[] = {"CONFIG_PCI_P2PDMA=y",
                                 "CONFIG_DMABUF_MOVE_NOTIFY=y"};
        std::vector<bool> found(2, false);

        const std::vector<std::string> candidates = {
            "/proc/config.gz",  // compressed; checked below via gzip-magic skip
            "/boot/config-" + release,
            "/usr/src/linux-" + release + "/.config",
            "/usr/src/linux/.config",
            "/usr/lib/modules/" + release + "/config",
            "/usr/lib/ostree-boot/config-" + release,
            "/usr/lib/kernel/config-" + release,
            "/usr/src/linux-headers-" + release + "/.config",
            "/lib/modules/" + release + "/build/.config",
        };

        for (const auto &path : candidates) {
            std::ifstream f(path);
            if (!f.good()) continue;
            // /proc/config.gz is gzipped; we skip it here (the kallsyms
            // fallback below covers that case in practice).
            if (path.find(".gz") != std::string::npos) continue;
            std::string line;
            while (std::getline(f, line)) {
                for (size_t i = 0; i < 2; ++i) {
                    if (!found[i] && line.find(needles[i]) != std::string::npos)
                        found[i] = true;
                }
                if (found[0] && found[1]) break;
            }
            if (found[0] && found[1]) break;
        }

        // Fallback: probe /proc/kallsyms for kernel symbols that exist ONLY
        // when the corresponding config is enabled.
        //
        // The previous substring match on "pci_p2pdma" was a FALSE POSITIVE:
        // the exported helper dma_pci_p2pdma_supported() is compiled in
        // whenever CONFIG_HAS_DMA is set — regardless of CONFIG_PCI_P2PDMA
        // (see include/linux/dma-mapping.h / kernel/dma/mapping.c) — so
        // kernels without P2PDMA passed this gate. Since the config-file
        // candidates above are typically invisible inside containers, this
        // fallback is the deciding probe in containerized deployments.
        //
        // Consequence observed in production on MI308X + bnxt_re (Thor2)
        // with kernel 6.6 lacking CONFIG_PCI_P2PDMA: the dmabuf MR path was
        // allowed, and amdgpu silently migrated the registered VRAM buffer
        // to GTT/system memory (mem_info_vram_used dropped by the buffer
        // size, mem_info_gtt_used grew by the same amount). GPU-side access
        // to the buffer collapsed from ~1838 GB/s to 115 GB/s (16x) and did
        // not recover after MR deregistration; on a KV-cache pool this
        // slowed attention kernels by 5-50x.
        //
        // The matching below is an exact symbol-name comparison (the third
        // kallsyms field, with the __pfx_ prefix stripped) against symbols
        // from drivers/pci/p2pdma.c, which is only compiled when
        // CONFIG_PCI_P2PDMA=y (the =n variants are static inline and never
        // appear in kallsyms).
        if (!found[0] || !found[1]) {
            std::ifstream f("/proc/kallsyms");
            if (f.good()) {
                std::string line;
                while (std::getline(f, line)) {
                    // kallsyms line format: "<addr> <type> <name> [module]"
                    size_t t1 = line.find(' ');
                    size_t t2 = (t1 == std::string::npos)
                                    ? std::string::npos
                                    : line.find(' ', t1 + 1);
                    if (t2 == std::string::npos) continue;
                    std::string name = line.substr(t2 + 1);
                    size_t sp = name.find(' ');
                    if (sp != std::string::npos) name.resize(sp);
                    // Strip the __pfx_ prefix used by newer kernels.
                    if (name.rfind("__pfx_", 0) == 0) name.erase(0, 6);

                    // Present in kallsyms iff CONFIG_PCI_P2PDMA=y.
                    if (!found[0] && (name == "pci_p2pdma_add_resource" ||
                                      name == "pci_p2pdma_distance_many" ||
                                      name == "pci_p2pdma_enable_store")) {
                        found[0] = true;
                    }
                    // NOTE: dma_buf_move_notify() is compiled with the
                    // dma-buf core (CONFIG_DMA_SHARED_BUFFER, see
                    // drivers/dma-buf/dma-buf.c), so this only proves the
                    // core exists, not that CONFIG_DMABUF_MOVE_NOTIFY=y.
                    // No single =y-only symbol exists for MOVE_NOTIFY; the
                    // overall gate is effectively decided by the P2PDMA
                    // check above.
                    if (!found[1] && name == "dma_buf_move_notify") {
                        found[1] = true;
                    }
                    if (found[0] && found[1]) break;
                }
            }
        }

        bool ok = found[0] && found[1];
        if (!ok) {
            LOG(WARNING)
                << "Kernel lacks CONFIG_PCI_P2PDMA / CONFIG_DMABUF_MOVE_NOTIFY "
                << "(p2pdma=" << found[0] << " move_notify=" << found[1]
                << "), HIP dmabuf MR registration disabled, falling back to "
                << "ibv_reg_mr() (which requires an amdgpu peermem driver). "
                << "Rebuild kernel with both options for GPU-direct RDMA.";
        }
        return ok;
    }();
    return supported;
}
#endif  // USE_HIP_DMABUF

std::string gidBytesToString(const uint8_t *raw) {
    std::string gid_str;
    char buf[16] = {0};
    const static size_t kGidLength = 16;
    for (size_t i = 0; i < kGidLength; ++i) {
        snprintf(buf, sizeof(buf), "%02x", raw[i]);
        gid_str += i == 0 ? buf : std::string(":") + buf;
    }
    return gid_str;
}
}  // namespace

RdmaContext::RdmaContext(RdmaTransport &engine, const std::string &device_name)
    : device_name_(device_name),
      engine_(engine),
      connect_pause_(
          [] { return static_cast<uint64_t>(getCurrentTimeInNano()); }),
      next_comp_channel_index_(0),
      next_comp_vector_index_(0),
      worker_pool_(nullptr),
      active_(true) {
    static std::once_flag g_once_flag;
    auto fork_init = []() {
        int ret = ibv_fork_init();
        if (ret)
            LOG(ERROR) << "RDMA context setup failed: fork compatibility: "
                       << strerror(ret);
    };
    std::call_once(g_once_flag, fork_init);
}

RdmaContext::~RdmaContext() {
    if (context_) deconstruct();
}

int RdmaContext::construct(size_t num_cq_list, size_t num_comp_channels,
                           uint8_t port, int gid_index, size_t max_cqe,
                           int max_endpoints) {
    if (num_cq_list == 0 || num_comp_channels == 0) {
        LOG(ERROR) << "Invalid RDMA completion configuration for device "
                   << device_name_ << ": num_cq_list=" << num_cq_list
                   << ", num_comp_channels=" << num_comp_channels;
        return ERR_INVALID_ARGUMENT;
    }

    // Create endpoint store based on configuration
    auto &config = globalConfig();
    if (config.workers_per_ctx <= 0) {
        LOG(ERROR) << "Invalid workers_per_ctx=" << config.workers_per_ctx
                   << " for device " << device_name_;
        return ERR_INVALID_ARGUMENT;
    }
    transfer_worker_count_ = config.workers_per_ctx;
    if (num_cq_list < static_cast<size_t>(transfer_worker_count_)) {
        LOG(INFO) << "Increasing RDMA CQ count for " << device_name_ << " from "
                  << num_cq_list << " to " << transfer_worker_count_
                  << " to keep each transfer worker on a dedicated CQ";
        num_cq_list = static_cast<size_t>(transfer_worker_count_);
    }
    endpoint_lifecycle_locks_.clear();
    endpoint_lifecycle_locks_.reserve(
        static_cast<size_t>(transfer_worker_count_));
    for (int i = 0; i < transfer_worker_count_; ++i)
        endpoint_lifecycle_locks_.push_back(std::make_unique<std::mutex>());
    switch (config.endpoint_store_type) {
        case EndpointStoreType::FIFO:
            endpoint_store_ =
                std::make_shared<FIFOEndpointStore>(max_endpoints);
            LOG(INFO) << "Using FIFO endpoint store";
            break;
        case EndpointStoreType::SIEVE:
        default:
            endpoint_store_ =
                std::make_shared<SIEVEEndpointStore>(max_endpoints);
            LOG(INFO) << "Using SIEVE endpoint store";
            break;
    }
    if (openRdmaDevice(device_name_, port, gid_index)) {
        LOG(ERROR) << "Failed to open device " << device_name_ << " on port "
                   << static_cast<int>(port) << " with GID " << gid_index;
        return ERR_CONTEXT;
    }
    peer_auto_gid_states_.configure(
        static_cast<uint32_t>(std::max(globalConfig().auto_gid_max_retries, 0)),
        auto_gid_selection_enabled_ && globalConfig().auto_gid_max_retries > 0);

    if (context_->num_comp_vectors <= 0) {
        LOG(ERROR) << "RDMA device " << device_name_
                   << " exposes no completion vectors";
        return ERR_CONTEXT;
    }

    pd_ = ibv_alloc_pd(context_);
    if (!pd_) {
        PLOG(ERROR) << "Failed to allocate new protection domain on device "
                    << device_name_;
        return ERR_CONTEXT;
    }

    num_comp_channel_ = num_comp_channels;
    comp_channel_ = new ibv_comp_channel *[num_comp_channels]();
    for (size_t i = 0; i < num_comp_channels; ++i) {
        comp_channel_[i] = ibv_create_comp_channel(context_);
        if (!comp_channel_[i]) {
            PLOG(ERROR) << "Failed to create completion channel on device "
                        << device_name_;
            return ERR_CONTEXT;
        }
    }

    event_fd_ = epoll_create1(0);
    if (event_fd_ < 0) {
        PLOG(ERROR) << "Failed to create epoll";
        return ERR_CONTEXT;
    }

    if (joinNonblockingPollList(event_fd_, context_->async_fd)) {
        LOG(ERROR) << "Failed to register context async fd to epoll";
        close(event_fd_);
        event_fd_ = -1;
        return ERR_CONTEXT;
    }

    for (size_t i = 0; i < num_comp_channel_; ++i)
        if (joinNonblockingPollList(event_fd_, comp_channel_[i]->fd)) {
            LOG(ERROR) << "Failed to register completion channel " << i
                       << " to epoll";
            close(event_fd_);
            event_fd_ = -1;
            return ERR_CONTEXT;
        }

    cq_list_.resize(num_cq_list);
    for (size_t i = 0; i < num_cq_list; ++i) {
        auto cq =
            ibv_create_cq(context_, max_cqe,
                          (void *)&cq_list_[i].outstanding /* CQ context */,
                          compChannel(), compVector());
        if (!cq) {
            PLOG(ERROR) << "Failed to create completion queue";
            close(event_fd_);
            event_fd_ = -1;
            return ERR_CONTEXT;
        }
        cq_list_[i].native = cq;
    }

#ifdef USE_MLX5DV
    {
        mlx5dv_context dv_ctx = {};
        dv_ctx.comp_mask = MLX5DV_CONTEXT_MASK_NUM_LAG_PORTS;
        if (mlx5dv_query_device(context_, &dv_ctx) == 0)
            num_lag_ports_ = dv_ctx.num_lag_ports;
    }
#endif

    if (config.use_rdma_dc) {
        if (std::string(engine_.getName()) != "rdma") {
            LOG(ERROR) << "MC_USE_RDMA_DC is only supported on rdma transport, "
                          "not "
                       << engine_.getName();
            return ERR_NOT_IMPLEMENTED;
        }
#ifndef USE_MLX5DV
        LOG(ERROR) << "MC_USE_RDMA_DC requires building Mooncake with "
                      "-DUSE_MLX5DV=ON";
        return ERR_NOT_IMPLEMENTED;
#else
        if (config.rdma_signal_interval > 1) {
            LOG(WARNING) << "RDMA DC mode forces every WR signaled on "
                         << device_name_ << "; ignoring rdma_signal_interval="
                         << config.rdma_signal_interval;
        }
        dc_context_ = std::make_unique<RdmaDcContext>(*this);
        const int dc_ret = dc_context_->construct(transfer_worker_count_,
                                                  config.rdma_dc_num_dci);
        if (dc_ret != 0) {
            dc_context_.reset();
            return dc_ret;
        }
#endif
    }

    native_notify_enabled_ = !dcEnabled() && engine_.notifyEnabled() &&
                             std::string(engine_.getName()) == "rdma";
    if (dcEnabled() && engine_.notifyEnabled()) {
        LOG(INFO) << "RDMA DC mode disables native RDMA notifications on "
                  << device_name_ << "; using OOB fallback";
    }
    if (!dcEnabled() && engine_.notifyEnabled()) {
        notify_channel_ = ibv_create_comp_channel(context_);
        const int flags =
            notify_channel_ ? fcntl(notify_channel_->fd, F_GETFL) : -1;
        if (flags == -1 ||
            fcntl(notify_channel_->fd, F_SETFL, flags | O_NONBLOCK) == -1) {
            PLOG(WARNING) << "No notification completion channel on "
                          << device_name_ << ", the notification workers poll";
            if (notify_channel_) ibv_destroy_comp_channel(notify_channel_);
            notify_channel_ = nullptr;
        }
    }
    if (native_notify_enabled_) {
        notify_cq_ = ibv_create_cq(context_, globalConfig().max_cqe, nullptr,
                                   notify_channel_, 0);
        if (!notify_cq_) {
            PLOG(ERROR) << "Failed to create notification completion queue";
            return ERR_CONTEXT;
        }
    }
    worker_pool_ = std::make_shared<WorkerPool>(*this, socketId());

#ifdef USE_MLX5DV
    LOG(INFO) << "RDMA device: " << context_->device->name << ", LID: " << lid_
              << ", GID: (GID_Index " << gid_index_ << ") " << gid()
              << ", num_lag_ports: " << (int)num_lag_ports_;
#else
    LOG(INFO) << "RDMA device: " << context_->device->name << ", LID: " << lid_
              << ", GID: (GID_Index " << gid_index_ << ") " << gid();
#endif
    if (dcEnabled()) {
        LOG(INFO) << "RDMA DC enabled on " << device_name_
                  << ": dct_num=" << dctNum() << ", dc_key=0x" << std::hex
                  << dcKey() << std::dec
                  << ", dci_per_worker=" << config.rdma_dc_num_dci;
    }

    return 0;
}

void RdmaContext::registerNotifyQp(
    uint32_t qp_num, const std::weak_ptr<RdmaEndPoint> &endpoint) {
    std::lock_guard<std::mutex> guard(notify_mutex_);
    notify_endpoints_[qp_num] = endpoint;
}

void RdmaContext::unregisterNotifyQp(uint32_t qp_num) {
    std::lock_guard<std::mutex> guard(notify_mutex_);
    notify_endpoints_.erase(qp_num);
}

void RdmaContext::dispatchNotificationCompletion(
    const ibv_wc &wc, std::vector<TransferMetadata::NotifyDesc> &received) {
    std::shared_ptr<RdmaEndPoint> endpoint;
    {
        std::lock_guard<std::mutex> guard(notify_mutex_);
        auto it = notify_endpoints_.find(wc.qp_num);
        if (it != notify_endpoints_.end()) endpoint = it->second.lock();
    }
    // Never acquire endpoint locks under notify_mutex_. Teardown takes them
    // in the opposite direction. The strong reference protects this callback.
    if (endpoint) endpoint->handleNotificationCompletion(wc, received);
}

int RdmaContext::pollNotificationCq() {
    if (!notify_cq_) return 0;
    ibv_wc completions[32];
    const int count = ibv_poll_cq(notify_cq_, 32, completions);
    if (count < 0) {
        PLOG(ERROR) << "Failed to poll notification completion queue";
        return count;
    }
    std::vector<TransferMetadata::NotifyDesc> received;
    for (int i = 0; i < count; ++i)
        dispatchNotificationCompletion(completions[i], received);
    for (const auto &message : received) engine_.meta()->pushNotify(message);
    return count;
}

void RdmaContext::ackNotifyEvents() {
    if (!notify_channel_) return;
    ibv_cq *cq = nullptr;
    void *cq_context = nullptr;
    // An event that is read and not acknowledged blocks ibv_destroy_cq().
    while (ibv_get_cq_event(notify_channel_, &cq, &cq_context) == 0)
        ibv_ack_cq_events(cq, 1);
}

bool RdmaContext::armNotificationCq() {
    ackNotifyEvents();
    return ibv_req_notify_cq(notify_cq_, 0) == 0;
}

int RdmaContext::socketId() {
    std::string path =
        "/sys/class/infiniband/" + device_name_ + "/device/numa_node";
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

int RdmaContext::deconstruct() {
    worker_pool_.reset();

    if (dc_context_) {
        dc_context_->deconstruct();
        dc_context_.reset();
    }

    // Graceful teardown order: QPs -> MRs.
    if (endpoint_store_) {
        endpoint_store_->disconnectQPs();

        // In normal graceful shutdown, reclaim should finish quickly.
        constexpr auto kReclaimTimeout = std::chrono::seconds(10);
        auto start = std::chrono::steady_clock::now();
        while (endpoint_store_->waitingListSize() > 0) {
            endpoint_store_->reclaimEndpoint();
            if (endpoint_store_->waitingListSize() == 0) break;
            if (std::chrono::steady_clock::now() - start > kReclaimTimeout) {
                LOG(WARNING) << "Endpoint reclaim timed out during graceful "
                                "shutdown; forcing QP destruction";
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        if (endpoint_store_->destroyQPs()) {
            LOG(ERROR) << "Failed to destroy all QPs before MR deregistration";
        }
    }

    // All endpoint QPs must be destroyed before the shared notification CQ.
    if (notify_cq_) {
        if (ibv_destroy_cq(notify_cq_)) {
            LOG(ERROR) << "Failed to destroy shared notification CQ";
        } else {
            notify_cq_ = nullptr;
        }
    }
    if (notify_channel_) {
        if (ibv_destroy_comp_channel(notify_channel_))
            LOG(ERROR) << "Failed to destroy notification completion channel";
        notify_channel_ = nullptr;
    }
    notify_endpoints_.clear();

    for (auto &[_, entry] : memory_region_map_) {
        if (!entry.mr) continue;  // skipped on a non-paired Data Direct NIC
        int ret = ibv_dereg_mr(entry.mr);
        if (ret) {
            LOG(ERROR) << "Failed to unregister memory region: "
                       << strerror(ret);
        }
    }
    memory_region_map_.clear();

    for (size_t i = 0; i < cq_list_.size(); ++i) {
        if (!cq_list_[i].native) continue;

        int ret = ibv_destroy_cq(cq_list_[i].native);
        if (ret) {
            LOG(ERROR) << "Failed to destroy completion queue: "
                       << strerror(ret);
        }
    }
    cq_list_.clear();

    if (event_fd_ >= 0) {
        if (close(event_fd_)) LOG(ERROR) << "Failed to close epoll fd";
        event_fd_ = -1;
    }

    if (comp_channel_) {
        for (size_t i = 0; i < num_comp_channel_; ++i)
            if (comp_channel_[i]) {
                int ret = ibv_destroy_comp_channel(comp_channel_[i]);
                if (ret)
                    LOG(ERROR) << "Failed to destroy completion channel: "
                               << strerror(ret);
            }
        delete[] comp_channel_;
        comp_channel_ = nullptr;
    }

    if (pd_) {
        int ret = ibv_dealloc_pd(pd_);
        if (ret)
            LOG(ERROR) << "Failed to deallocate protection domain: "
                       << strerror(ret);
        pd_ = nullptr;
    }

    if (context_) {
        int ret = ibv_close_device(context_);
        if (ret)
            LOG(ERROR) << "Failed to close device context: " << strerror(ret);
        context_ = nullptr;
    }

    return 0;
}

int RdmaContext::exportDmabuf(void *addr, size_t length, DmabufExport &out) {
    out = DmabufExport{};
    (void)addr;  // unused on the host-only (#else) build
    (void)length;
    const bool data_direct = globalConfig().rdma_data_direct;
    if (data_direct) {
#ifdef USE_CUDA
        if (!dataDirectRegMr()) return ERR_CONTEXT;
#else
        LOG(ERROR) << "MC_RDMA_DATA_DIRECT requires a CUDA build";
        return ERR_CONTEXT;
#endif
    }
#if defined(USE_MLU) || defined(USE_MACA) || defined(USE_CUDA) || \
    defined(USE_SUPA)
    // Decide host vs GPU without assuming the presence of nvidia-peermem. Host
    // memory uses the plain ibv_reg_mr() path. GPU memory is exported once as a
    // dma_buf fd that every NIC then imports, so the driver keeps a single
    // BAR1 window for the buffer instead of one per NIC.
    CUmemorytype memType{};
    CUresult result = MOONCAKE_CUDA_SYMBOL(cuPointerGetAttribute)(
        &memType, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, (CUdeviceptr)addr);

#if defined(USE_MACA)
    const bool is_gpu_memory =
        memType == CU_MEMORYTYPE_DEVICE || memType == CU_MEMORYTYPE_UNIFIED;
#else
    const bool is_gpu_memory = memType == CU_MEMORYTYPE_DEVICE;
#endif

    if (result != CUDA_SUCCESS || memType == CU_MEMORYTYPE_HOST) {
        out.method = DmabufExport::Method::kHostReg;
#if defined(USE_CUDA) || defined(USE_SUPA) || defined(USE_MACA)
    } else if (is_gpu_memory && globalConfig().with_nvidia_peermem &&
               !data_direct) {
        // WITH_NVIDIA_PEERMEM env var is set: use ibv_reg_mr() directly for
        // GPU memory (requires the nvidia-peermem kernel module to be loaded).
        out.method = DmabufExport::Method::kHostReg;
#endif
    } else if (is_gpu_memory) {
#if defined(USE_CUDA) || defined(USE_SUPA)
        // Ensure a CUDA context is current — worker threads or callers
        // from non-CUDA threads may lack one.
        unsigned int devOrd = 0;
        result = MOONCAKE_CUDA_SYMBOL(cuPointerGetAttribute)(
            &devOrd, CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL, (CUdeviceptr)addr);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to get CUDA device ordinal: " << result;
            return ERR_CONTEXT;
        }
        CUdevice cuDev;
        result = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&cuDev, devOrd);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to get CUDA device: " << result;
            return ERR_CONTEXT;
        }
        CUcontext cuCtx;
        result = MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRetain)(&cuCtx, cuDev);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to retain CUDA primary context: " << result;
            return ERR_CONTEXT;
        }
        result = MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(cuCtx);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR) << "Failed to set CUDA context current: " << result;
            MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease)(cuDev);
            return ERR_CONTEXT;
        }
        // Remember which PCI root the GPU hangs off: Data Direct registration
        // only works on NICs whose Data Direct function shares that root.
        {
            char pci_bus_id[32] = {0};
            if (MOONCAKE_CUDA_SYMBOL(cuDeviceGetPCIBusId)(
                    pci_bus_id, sizeof(pci_bus_id), cuDev) == CUDA_SUCCESS)
                out.pci_root = pciSysfsRoot(pci_bus_id);
        }

        // Use cuMemGetAddressRange to get the true allocation base and
        // size — addr may sit at an offset within a larger cudaMalloc
        // block (e.g. PyTorch caching allocator packs multiple tensors
        // into one allocation).  cuMemGetHandleForAddressRange requires
        // the exact allocation boundaries.
#endif
        CUdeviceptr allocBase;
        size_t allocSize;
        result = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(
            &allocBase, &allocSize, (CUdeviceptr)addr);
        if (result != CUDA_SUCCESS) {
            const char *errStr;
            MOONCAKE_CUDA_SYMBOL(cuGetErrorString)(result, &errStr);
            LOG(ERROR) << "Failed to call cuMemGetAddressRange for "
                       << (uintptr_t)addr << " cuda error=" << errStr;
#if defined(USE_CUDA) || defined(USE_SUPA)
            MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease)(cuDev);
#endif
            return ERR_CONTEXT;
        }

        int dmabuf_fd;
        // Without Data Direct, flags must be 0: the PCIE-BAR1 mapping flag is
        // rejected (error 801) on some GPU/driver combinations (e.g. B200).
        unsigned long long export_flags = 0;
#if defined(USE_MACA)
        // dmabuf allocation offset for maca platform
        size_t dmabuf_fd_offset = 0;
        // MACA attaches a non-zero offset to a DMA-BUF exported from a
        // finegrained allocation. ibv_reg_dmabuf_mr() needs that offset, so
        // the legacy export API cannot be used here.
        result = mcMemGetHandleForAddressRangeExt(
            &dmabuf_fd, reinterpret_cast<void *>(allocBase), allocSize,
            mcMemHandleTypePosixFileDescriptor, export_flags,
            &dmabuf_fd_offset);
        CUdeviceptr exportBase = allocBase;
        size_t exportSize = allocSize;
        uint64_t exportOffset =
            (uintptr_t)addr - (uintptr_t)allocBase + dmabuf_fd_offset;
#else
        // cuMemGetAddressRange() only reports the mapping that contains addr.
        // For memory allocated through the CUDA virtual memory management API
        // (cuMemCreate + cuMemMap), as used by PyTorch's
        // PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True, that mapping is a
        // single growth chunk — 20 MiB by default, see c10's
        // large_segment_size / large_segment_size_mb — even though the
        // surrounding VA reservation is contiguous and orders of magnitude
        // larger. Exporting only that chunk makes offset + length exceed the
        // resulting dma_buf, and ibv_reg_dmabuf_mr() below then fails with
        // EINVAL for every buffer larger than one chunk (Mooncake#2511).
        //
        // The opposite case matters too: when the allocation is LARGER than
        // the range being registered (a sub-range of one big cudaMalloc, e.g.
        // each pre-touch block of a KV cache in preTouchMemory(), or several
        // buffers carved out of one allocation), exporting the whole
        // allocation makes every ibv_reg_dmabuf_mr() import map the full
        // allocation through BAR1. N concurrent imports of an N-way split then
        // exhaust BAR1 and fail with ENOMEM, notably on MIG instances.
        //
        // So whenever the reported allocation is not exactly the range the
        // caller is about to register, export exactly [addr, addr + length).
        // cuMemGetHandleForAddressRange() accepts a range spanning several
        // mappings as long as they are contiguously mapped, which is precisely
        // the expandable-segment layout. The export base is page-aligned so
        // that offset % page_size == iova % page_size, which
        // ibv_reg_dmabuf_mr() requires.
        const size_t page = (size_t)sysconf(_SC_PAGESIZE);
        CUdeviceptr exportBase = allocBase;
        // cuMemGetHandleForAddressRange() requires a page-aligned size, but
        // cuMemGetAddressRange() reports the size the caller passed to
        // cudaMalloc(), which need not be a page multiple. Round it up, as the
        // sub-range branch below does for its own range.
        size_t exportSize = (allocSize + page - 1) & ~(size_t)(page - 1);
        uint64_t exportOffset = (uintptr_t)addr - (uintptr_t)allocBase;
        if (length > 0 && (exportOffset != 0 || length != allocSize)) {
            uintptr_t aligned = (uintptr_t)addr & ~(uintptr_t)(page - 1);
            if (aligned < (uintptr_t)allocBase) aligned = (uintptr_t)allocBase;
            exportBase = (CUdeviceptr)aligned;
            exportOffset = (uintptr_t)addr - aligned;
            exportSize =
                (exportOffset + length + page - 1) & ~(size_t)(page - 1);
            VLOG(1) << "dma_buf: reported allocation for " << (uintptr_t)addr
                    << " (base=" << (uintptr_t)allocBase
                    << " size=" << allocSize << ") differs from the " << length
                    << "-byte range being registered; exporting"
                    << " the requested range instead (base="
                    << (uintptr_t)exportBase << " size=" << exportSize
                    << "). Expected for CUDA VMM allocations such as PyTorch"
                       " expandable_segments, and for sub-ranges of a larger"
                       " allocation.";
        }
#ifdef USE_CUDA
        if (data_direct)
            export_flags = CU_MEM_RANGE_FLAG_DMA_BUF_MAPPING_TYPE_PCIE;
#endif
        result = MOONCAKE_CUDA_SYMBOL(cuMemGetHandleForAddressRange)(
            &dmabuf_fd, exportBase, exportSize,
            CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD, export_flags);
#endif
        if (result != CUDA_SUCCESS) {
            const char *errStr;
            MOONCAKE_CUDA_SYMBOL(cuGetErrorString)(result, &errStr);
            LOG(ERROR) << "Failed to retrieve dmabuf for " << (uintptr_t)addr
                       << " base=" << (uintptr_t)exportBase
                       << " size=" << exportSize << " flags=" << export_flags
                       << " cuda error=" << errStr;
#if defined(USE_CUDA) || defined(USE_SUPA)
            MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease)(cuDev);
#endif
            return ERR_CONTEXT;
        }
        out.method = DmabufExport::Method::kDmabufReg;
        out.fd = dmabuf_fd;
        out.offset = exportOffset;
#if defined(USE_CUDA) || defined(USE_SUPA)
        MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease)(cuDev);
#endif
    }
#elif defined(USE_HIP_DMABUF)
    hipPointerAttribute_t hipAttr{};
    hipError_t hipRes = hipPointerGetAttributes(&hipAttr, addr);

    if (hipRes != hipSuccess || hipAttr.type == hipMemoryTypeHost ||
        hipAttr.type == hipMemoryTypeUnregistered) {
        // Host memory — standard ibv_reg_mr() path.
        out.method = DmabufExport::Method::kHostReg;
    } else if (hipAttr.type == hipMemoryTypeManaged) {
        // Managed (unified) memory pages can migrate between host and device;
        // hsa_amd_portable_export_dmabuf captures the device-side handle at
        // export time only, making the dmabuf fd stale after migration. Fall
        // back to ibv_reg_mr() for safety.
        LOG(WARNING) << "HIP managed memory at " << (uintptr_t)addr
                     << " — dmabuf export skipped (pages may migrate); "
                        "falling back to ibv_reg_mr";
        out.method = DmabufExport::Method::kHostReg;
    } else if (hipAttr.type == hipMemoryTypeDevice &&
               !isKernelDmabufSupported()) {
        // Kernel lacks CONFIG_PCI_P2PDMA / CONFIG_DMABUF_MOVE_NOTIFY —
        // ibv_reg_dmabuf_mr may succeed but transfers will silently fail.
        // Fall back to ibv_reg_mr() instead.
        out.method = DmabufExport::Method::kHostReg;
    } else if (hipAttr.type == hipMemoryTypeDevice) {
        // Device memory + kernel support — export the dmabuf fd.
        // Pin to the owning device for the duration of the export calls.
        struct HipDeviceGuard {
            int prev_device = 0;
            bool need_restore = false;
            bool set_ok = false;
            explicit HipDeviceGuard(int target_device) {
                if (hipGetDevice(&prev_device) == hipSuccess) {
                    need_restore = (prev_device != target_device);
                }
                set_ok = (hipSetDevice(target_device) == hipSuccess);
            }
            ~HipDeviceGuard() {
                if (need_restore) {
                    (void)hipSetDevice(prev_device);
                }
            }
        } dev_guard(hipAttr.device);
        if (!dev_guard.set_ok) {
            LOG(ERROR) << "Failed to set HIP device to " << hipAttr.device
                       << " for dmabuf export of " << (uintptr_t)addr;
            return ERR_CONTEXT;
        }

        // Get the allocation base + size, since `addr` may sit at an offset
        // within a larger hipMalloc block (caching allocators pack tensors).
        hipDeviceptr_t allocBase = nullptr;
        size_t allocSize = 0;
        hipRes = hipMemGetAddressRange(&allocBase, &allocSize,
                                       reinterpret_cast<hipDeviceptr_t>(addr));
        if (hipRes != hipSuccess) {
            LOG(ERROR) << "Failed to call hipMemGetAddressRange for "
                       << (uintptr_t)addr
                       << " hip error=" << hipGetErrorString(hipRes);
            return ERR_CONTEXT;
        }

        int dmabuf_fd = -1;
        uint64_t hsa_dmabuf_offset = 0;
        hsa_status_t hsaRes = hsa_amd_portable_export_dmabuf(
            allocBase, allocSize, &dmabuf_fd, &hsa_dmabuf_offset);
        if (hsaRes != HSA_STATUS_SUCCESS) {
            const char *hsaErr = nullptr;
            hsa_status_string(hsaRes, &hsaErr);
            LOG(ERROR) << "Failed to retrieve dmabuf for " << (uintptr_t)addr
                       << " base=" << (uintptr_t)allocBase
                       << " size=" << allocSize
                       << " hsa error=" << (hsaErr ? hsaErr : "unknown");
            return ERR_CONTEXT;
        }

        out.method = DmabufExport::Method::kDmabufReg;
        out.fd = dmabuf_fd;
        // Offset within the dmabuf-backed region: distance from the
        // allocation base, plus any offset hsa returned for the export.
        out.offset = (uintptr_t)addr - (uintptr_t)allocBase + hsa_dmabuf_offset;
        out.alloc_base = allocBase;
        out.device = hipAttr.device;
    }
#elif defined(USE_HYGON_DMABUF)
    CUmemorytype memType;
    CUresult result = cuPointerGetAttribute(
        &memType, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, (CUdeviceptr)addr);

    if (result != CUDA_SUCCESS || memType != CU_MEMORYTYPE_DEVICE) {
        out.method = DmabufExport::Method::kHostReg;
    } else {
        CUdeviceptr allocBase = 0;
        size_t allocSize = 0;
        result =
            cuMemGetAddressRange(&allocBase, &allocSize, (CUdeviceptr)addr);
        if (result != CUDA_SUCCESS) {
            const char *errStr = nullptr;
            cuGetErrorString(result, &errStr);
            LOG(ERROR) << "Failed to call cuMemGetAddressRange for "
                       << (uintptr_t)addr
                       << " cuda error=" << (errStr ? errStr : "unknown");
            return ERR_CONTEXT;
        }

        int dmabuf_fd = -1;
        uint64_t hsa_dmabuf_offset = 0;
        hsa_status_t hsaRes = hsa_amd_portable_export_dmabuf(
            reinterpret_cast<void *>(allocBase), allocSize, &dmabuf_fd,
            &hsa_dmabuf_offset);
        if (hsaRes != HSA_STATUS_SUCCESS) {
            const char *hsaErr = nullptr;
            hsa_status_string(hsaRes, &hsaErr);
            LOG(ERROR) << "Failed to retrieve dmabuf for " << (uintptr_t)addr
                       << " base=" << (uintptr_t)allocBase
                       << " size=" << allocSize
                       << " hsa error=" << (hsaErr ? hsaErr : "unknown");
            return ERR_CONTEXT;
        }

        out.method = DmabufExport::Method::kDmabufReg;
        out.fd = dmabuf_fd;
        out.offset = (uintptr_t)addr - (uintptr_t)allocBase + hsa_dmabuf_offset;
    }
#else
    out.method = DmabufExport::Method::kHostReg;
#endif
    return 0;
}

void RdmaContext::closeDmabufExport(DmabufExport &exp) {
    if (exp.fd >= 0) {
        if (close(exp.fd) != 0) {
            PLOG(WARNING) << "Failed to close dmabuf fd";
        }
        exp.fd = -1;
    }
}

int RdmaContext::registerMemoryRegionInternal(void *addr, size_t length,
                                              int access,
                                              const DmabufExport &exp,
                                              MemoryRegionMeta &mrMeta) {
    if (length > (size_t)globalConfig().max_mr_size) {
        // #2017: registerLocalMemory auto-chunks buffers to <= max_mr_size, so
        // no larger buffer should reach here. Fail loudly instead of silently
        // truncating the MR — a truncated MR advertises bytes past the
        // registered region and causes IBV_WC_REM_ACCESS_ERR on RDMA ops whose
        // target lands past the boundary.
        LOG(ERROR) << "Buffer length " << length
                   << " exceeds device max_mr_size "
                   << globalConfig().max_mr_size
                   << " (should have been chunked before registration, #2017)";
        return ERR_INVALID_ARGUMENT;
    }
    mrMeta.addr = addr;
    mrMeta.length = length;
#if defined(USE_MLU) || defined(USE_MACA) || defined(USE_CUDA) || \
    defined(USE_HIP_DMABUF) || defined(USE_HYGON_DMABUF) || defined(USE_SUPA)
    if (exp.method == DmabufExport::Method::kDmabufReg) {
        // #5015: a DMA-BUF MR whose start is 2^k-aligned (k >= 32) and whose
        // length exceeds 2^k wraps every 2^k bytes, so an RDMA READ/WRITE at
        // offset X silently lands at X mod 2^k. The wrap is below Mooncake:
        // torvalds/linux@15fe76e23615 ("RDMA/umem: Fix truncation for block
        // sizes >= 4G") left __rdma_block_iter_next() advancing block offset
        // and step in 32-bit, so a block of >= 4 GiB never advances and every
        // later block maps to the first. A single such block (length == align)
        // never advances and is clean, so only a longer MR wraps. Warn so it is
        // not silent. The check is VA-only: the kernel also considers the DMA
        // address, so it may fire on some hosts that are not affected.
        uintptr_t start = (uintptr_t)addr;
        size_t align = start & (~start + 1);  // largest 2^k dividing start
        if (align >= (size_t(1) << 32) && length > align) {
            LOG(WARNING) << "DMA-BUF MR at " << addr << " length " << length
                         << " starts on a " << align
                         << "-byte boundary and may wrap every " << align
                         << " bytes, corrupting RDMA offsets past that point "
                            "(#5015, kernel block-iter truncation fixed in "
                            "torvalds/linux@15fe76e23615). A kernel with that "
                            "fix is unaffected; otherwise set MC_MAX_MR_SIZE "
                            "<= 4GiB or register through nvidia-peermem "
                            "(ibv_reg_mr) instead.";
        }
        // Import the shared dma_buf fd into this NIC's PD. The fd is kept open
        // by the caller until every NIC has registered; this MR takes its own
        // reference, so all NICs share one dma_buf object (and one BAR1
        // window).
#ifdef USE_CUDA
        // Under MC_RDMA_DATA_DIRECT_PAIRING a NIC that is not Data
        // Direct-paired with the buffer's GPU cannot register this memory at
        // all: the Data Direct call fails with ENOTSUPP, and so does a plain
        // dma-buf registration of the shared export (it was made with the
        // PCIe mapping flag). Record a region without an MR (keys read as 0,
        // like a placeholder context); the paired topology never routes a
        // transfer to such a NIC, and discovery already rejected any layout
        // where the pairing cannot hold. Without the pairing flag the
        // registration proceeds and fails loudly, as before this change.
        if (globalConfig().rdma_data_direct &&
            globalConfig().rdma_data_direct_pairing &&
            !dataDirectPairedWith(exp)) {
            mrMeta.mr = nullptr;
            return 0;
        }
        if (globalConfig().rdma_data_direct) {
            auto reg_mr = dataDirectRegMr();
            if (!reg_mr) return ERR_CONTEXT;
            const size_t prefix = (uintptr_t)addr % getpagesize();
            if (exp.offset < prefix ||
                prefix > (size_t)globalConfig().max_mr_size - length) {
                LOG(ERROR) << "Cannot align Data Direct memory region at "
                           << addr << " length " << length << " dmabuf_offset "
                           << exp.offset;
                return ERR_INVALID_ARGUMENT;
            }
            mrMeta.mr = reg_mr(pd_, exp.offset - prefix, length + prefix,
                               (uintptr_t)addr - prefix, exp.fd, access,
                               MLX5DV_REG_DMABUF_ACCESS_DATA_DIRECT);
        } else
#endif
        {
            mrMeta.mr = ibv_reg_dmabuf_mr(pd_, exp.offset, length,
                                          (uintptr_t)addr, exp.fd, access);
        }
    } else {
        mrMeta.mr = ibv_reg_mr(pd_, addr, length, access);
    }
#else
    (void)exp;
    mrMeta.mr = ibv_reg_mr(pd_, addr, length, access);
#endif
    if (!mrMeta.mr) {
        // Capture errno before PLOG touches it: the transport needs to tell
        // the HugeTLB sub-view EINVAL apart from every other failure so it can
        // retry with a widened range (see
        // RdmaTransport::registerLocalMemoryInternal).
        const int saved_errno = errno;
        PLOG(ERROR) << "Failed to register memory " << addr << " length "
                    << length << " dmabuf_offset " << exp.offset << " on "
                    << device_name_ << " MC_RDMA_DATA_DIRECT="
                    << globalConfig().rdma_data_direct;
        return saved_errno == EINVAL ? ERR_CONTEXT_EINVAL : ERR_CONTEXT;
    }
    return 0;
}

bool RdmaContext::dataDirectPairedWith(const DmabufExport &exp) {
    std::call_once(data_direct_root_once_, [this]() {
        data_direct_root_ = dataDirectSysfsRoot(context_);
        if (data_direct_root_.empty()) {
            LOG(INFO) << device_name_
                      << ": no Data Direct function reported by libmlx5; "
                         "assuming every GPU is reachable through Data Direct";
        } else {
            VLOG(1) << device_name_ << ": Data Direct function under "
                    << data_direct_root_;
        }
    });
    if (exp.pci_root.empty() || data_direct_root_.empty()) return true;
    if (exp.pci_root == data_direct_root_) return true;
    if (!data_direct_mismatch_logged_.exchange(true)) {
        LOG(WARNING) << device_name_ << ": Data Direct function is under "
                     << data_direct_root_ << " but the GPU memory is under "
                     << exp.pci_root
                     << "; not registering it on this NIC (its keys read as "
                        "0). The topology keeps this NIC out of that GPU's "
                        "HCA list.";
    }
    return false;
}

int RdmaContext::registerMemoryRegion(void *addr, size_t length, int access,
                                      const DmabufExport &exp) {
    // Placeholder context for a failed RNIC: no PD to register against.
    if (!pd_) return 0;
    MemoryRegionMeta mrMeta;
    int ret = registerMemoryRegionInternal(addr, length, access, exp, mrMeta);
    if (ret != 0) {
        return ret;
    }
    RWSpinlock::WriteGuard guard(memory_regions_lock_);
    memory_region_map_[reinterpret_cast<uintptr_t>(mrMeta.addr)] = mrMeta;
    return 0;
}

int RdmaContext::registerMemoryRegion(void *addr, size_t length, int access) {
    if (!pd_) return 0;  // placeholder context: skip the dma_buf export too
    // Single-NIC convenience path: export, register, and close the fd here.
    // The shared-fd benefit only matters when a buffer is registered against
    // multiple NICs (see RdmaTransport::registerLocalMemoryInternal).
    DmabufExport exp;
    int ret = exportDmabuf(addr, length, exp);
    if (ret != 0) {
        return ret;
    }
    ret = registerMemoryRegion(addr, length, access, exp);
    closeDmabufExport(exp);
    return ret;
}

int RdmaContext::unregisterMemoryRegion(void *addr) {
    RWSpinlock::WriteGuard guard(memory_regions_lock_);
    auto iter = findMemoryRegionContaining(reinterpret_cast<uintptr_t>(addr));
    if (iter == memory_region_map_.end()) {
        return 0;
    }
    if (!iter->second.mr) {  // skipped on a non-paired Data Direct NIC
        memory_region_map_.erase(iter);
        return 0;
    }
    if (ibv_dereg_mr(iter->second.mr)) {
        LOG(ERROR) << "Failed to unregister memory " << addr;
        return ERR_CONTEXT;
    }
    // No MADV_DOFORK here (reverted #3660): libibverbs already restores the
    // fork state of a plain host MR inside ibv_dereg_mr(), while dma-buf and
    // device ranges never carried MADV_DONTFORK and madvise() on them only
    // fails with EINVAL/ENOMEM (see issue #3639).
    memory_region_map_.erase(iter);
    return 0;
}

int RdmaContext::preTouchMemory(void *addr, size_t length) {
    if (!pd_) return 0;  // placeholder context
    DmabufExport exp;
    int ret = exportDmabuf(addr, length, exp);
    if (ret != 0) {
        return ret;
    }
    MemoryRegionMeta mrMeta;
    ret = registerMemoryRegionInternal(addr, length, IBV_ACCESS_LOCAL_WRITE,
                                       exp, mrMeta);
    // The MR (if created) holds its own reference, so closing the fd now is
    // safe and does not affect the subsequent dereg.
    closeDmabufExport(exp);
    if (ret != 0) {
        // Propagates ERR_CONTEXT_EINVAL unchanged: the fault-in attempt runs
        // before any MR is recorded, so the transport can retry it widened.
        return ret;
    }
    if (!mrMeta.mr) return 0;  // skipped on a non-paired Data Direct NIC
    return ibv_dereg_mr(mrMeta.mr);
}

uint32_t RdmaContext::rkey(void *addr) {
    // Placeholder context holds no MRs; its zero key is never selected.
    if (!pd_) return 0;
    RWSpinlock::ReadGuard guard(memory_regions_lock_);
    auto iter = findMemoryRegionContaining(reinterpret_cast<uintptr_t>(addr));
    if (iter != memory_region_map_.end())
        return iter->second.mr ? iter->second.mr->rkey : 0;

    LOG(ERROR) << "Address " << addr << " rkey not found for " << deviceName();
    return 0;
}

uint32_t RdmaContext::lkey(void *addr) {
    if (!pd_) return 0;  // see rkey()
    RWSpinlock::ReadGuard guard(memory_regions_lock_);
    auto iter = findMemoryRegionContaining(reinterpret_cast<uintptr_t>(addr));
    if (iter != memory_region_map_.end())
        return iter->second.mr ? iter->second.mr->lkey : 0;

    LOG(ERROR) << "Address " << addr << " lkey not found for " << deviceName();
    return 0;
}

RdmaContext::MemoryRegionMap::iterator RdmaContext::findMemoryRegionContaining(
    uintptr_t addr) {
    auto upper = memory_region_map_.upper_bound(addr);
    if (upper == memory_region_map_.begin()) {
        return memory_region_map_.end();
    }
    auto candidate = std::prev(upper);
    return containsAddress(candidate->second, addr) ? candidate
                                                    : memory_region_map_.end();
}

RdmaContext::MemoryRegionMap::const_iterator
RdmaContext::findMemoryRegionContaining(uintptr_t addr) const {
    auto upper = memory_region_map_.upper_bound(addr);
    if (upper == memory_region_map_.begin()) {
        return memory_region_map_.end();
    }
    auto candidate = std::prev(upper);
    return containsAddress(candidate->second, addr) ? candidate
                                                    : memory_region_map_.end();
}

std::shared_ptr<RdmaEndPoint> RdmaContext::endpoint(
    const std::string &peer_nic_path) {
    int cq_index = cqIndexForPeer(peer_nic_path);
    if (cq_index < 0) return nullptr;
    return endpoint(peer_nic_path, cq_index);
}

std::shared_ptr<RdmaEndPoint> RdmaContext::endpoint(
    const std::string &peer_nic_path, int cq_index) {
    if (cq_list_.empty()) {
        LOG(ERROR) << "No CQ available for endpoint on " << deviceName();
        return nullptr;
    }

    if (!active_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "Context is not active: " << deviceName();
        return nullptr;
    }

    if (peer_nic_path.empty()) {
        LOG(ERROR) << "Invalid peer NIC path: " << deviceName();
        return nullptr;
    }

    auto endpoint = endpoint_store_->getEndpoint(peer_nic_path);
    if (endpoint) {
        return endpoint;
    }

    endpoint =
        endpoint_store_->insertEndpoint(peer_nic_path, this, cq(cq_index));
    endpoint_store_->reclaimEndpoint();
    return endpoint;
}

std::shared_ptr<RdmaEndPoint> RdmaContext::findEndpoint(
    const std::string &peer_nic_path) {
    if (!endpoint_store_) return nullptr;
    return endpoint_store_->getEndpoint(peer_nic_path);
}

std::shared_ptr<RdmaEndPoint> RdmaContext::getEndpointByPtr(
    const RdmaEndPoint *endpoint_ptr) {
    return endpoint_store_->getEndpointByPtr(endpoint_ptr);
}

int RdmaContext::disconnectAllEndpoints() {
    const int dc_ret = dc_context_ ? dc_context_->drainAllDcis() : 0;
    const int ep_ret = endpoint_store_ ? endpoint_store_->disconnectQPs() : 0;
    return dc_ret ? dc_ret : ep_ret;
}

int RdmaContext::deleteEndpoint(const std::string &peer_nic_path) {
    return endpoint_store_->deleteEndpoint(peer_nic_path);
}

int RdmaContext::deleteEndpointByPtr(const RdmaEndPoint *endpoint_ptr) {
    // Tearing an endpoint down (path failure / QP fatal) means this peer is
    // failing; pause active reconnection to its address so the CQ poller isn't
    // blocked re-handshaking a likely-gone peer.
    //
    // Resolve the peer path *inside* the store, under its lock: the raw pointer
    // may already be freed (e.g. an IBV_EVENT_QP_FATAL racing endpoint
    // destruction), so we must not dereference it here. The store only compares
    // pointer identity and returns the path from the live map key, and we arm
    // the pause only if the endpoint was actually found. No-op when TTL is 0.
    std::string deleted_peer_nic_path;
    int ret = endpoint_store_->deleteEndpointByPtr(endpoint_ptr,
                                                   &deleted_peer_nic_path);
    if (!deleted_peer_nic_path.empty()) pauseConnect(deleted_peer_nic_path);
    return ret;
}

void RdmaContext::pauseConnect(const std::string &peer_nic_path) {
    int ttl_ms = globalConfig().conn_pause_ttl_ms;
    if (ttl_ms <= 0) return;  // disabled
    auto server_name = getServerNameFromNicPath(peer_nic_path);
    if (server_name.empty()) return;
    connect_pause_.pauseFor(server_name,
                            static_cast<uint64_t>(ttl_ms) * 1000000ull);
}

bool RdmaContext::isConnectPaused(const std::string &peer_nic_path) {
    if (globalConfig().conn_pause_ttl_ms <= 0) return false;  // disabled
    auto server_name = getServerNameFromNicPath(peer_nic_path);
    if (server_name.empty()) return false;
    return connect_pause_.isPaused(server_name);
}

void RdmaContext::pruneConnectPause() { connect_pause_.prune(); }

void RdmaContext::reclaimEndpoints() { endpoint_store_->reclaimEndpoint(); }

size_t RdmaContext::waitingListSize() const {
    return endpoint_store_->waitingListSize();
}

void RdmaContext::testOnlyInsertWaiting(std::shared_ptr<RdmaEndPoint> ep) {
    endpoint_store_->testOnlyInsertWaiting(std::move(ep));
}

bool RdmaContext::dcEnabled() const {
    return dc_context_ && dc_context_->initialized();
}

uint32_t RdmaContext::dctNum() const {
    return dc_context_ ? dc_context_->dctNum() : 0;
}

uint64_t RdmaContext::dcKey() const {
    return dc_context_ ? dc_context_->dcKey() : 0;
}

size_t RdmaContext::getTotalQPNumber() const {
    return (endpoint_store_ ? endpoint_store_->getTotalQPNumber() : 0) +
           (dc_context_ ? dc_context_->getTotalQPNumber() : 0);
}

std::string RdmaContext::nicPath() const {
    return MakeNicPath(engine_.rdma_server_name_, device_name_);
}

std::string RdmaContext::gid() const { return gidSelection().gid; }

GidSelectionSnapshot RdmaContext::gidSelection() const {
    std::lock_guard<std::mutex> guard(gid_lock_);
    return {gidBytesToString(gid_.raw), gid_index_};
}

int RdmaContext::gidIndex() const {
    std::lock_guard<std::mutex> guard(gid_lock_);
    return gid_index_;
}

ibv_cq *RdmaContext::cq(int cq_index) {
    if (cq_list_.empty()) return nullptr;
    if (cq_index < 0) return nullptr;
    return cq_list_[static_cast<size_t>(cq_index) % cq_list_.size()].native;
}

int RdmaContext::postingThreadForPeer(const std::string &peer_nic_path) const {
    if (transfer_worker_count_ <= 0) {
        LOG(ERROR) << "Invalid transfer_worker_count_="
                   << transfer_worker_count_ << " for endpoint on "
                   << deviceName();
        return -1;
    }
    return static_cast<int>(std::hash<std::string>{}(peer_nic_path) %
                            static_cast<size_t>(transfer_worker_count_));
}

int RdmaContext::cqIndexForPostingThread(int thread_id) const {
    const int cq_count = cqCount();
    if (cq_count <= 0 || thread_id < 0) return -1;
    if (thread_id < cq_count) return thread_id;
    return thread_id % cq_count;
}

int RdmaContext::cqIndexForPeer(const std::string &peer_nic_path) const {
    return cqIndexForPostingThread(postingThreadForPeer(peer_nic_path));
}

std::unique_lock<std::mutex> RdmaContext::lockEndpointLifecycle(
    const std::string &peer_nic_path) const {
    const int owner_thread = postingThreadForPeer(peer_nic_path);
    if (owner_thread < 0 ||
        static_cast<size_t>(owner_thread) >= endpoint_lifecycle_locks_.size()) {
        return std::unique_lock<std::mutex>();
    }
    return std::unique_lock<std::mutex>(
        *endpoint_lifecycle_locks_[owner_thread]);
}

std::vector<std::unique_lock<std::mutex>>
RdmaContext::lockAllEndpointLifecycles() const {
    std::vector<std::unique_lock<std::mutex>> locks;
    locks.reserve(endpoint_lifecycle_locks_.size());
    for (auto &lifecycle_lock : endpoint_lifecycle_locks_) {
        locks.emplace_back(*lifecycle_lock);
    }
    return locks;
}

ibv_comp_channel *RdmaContext::compChannel() {
    int index = (next_comp_channel_index_++) % num_comp_channel_;
    return comp_channel_[index];
}

int RdmaContext::compVector() {
    return (next_comp_vector_index_++) % context_->num_comp_vectors;
}

static inline int ipv6_addr_v4mapped(const struct in6_addr *a) {
    return ((a->s6_addr32[0] | a->s6_addr32[1]) |
            (a->s6_addr32[2] ^ htonl(0x0000ffff))) == 0UL ||
           /* IPv4 encoded multicast addresses */
           (a->s6_addr32[0] == htonl(0xff0e0000) &&
            ((a->s6_addr32[1] | (a->s6_addr32[2] ^ htonl(0x0000ffff))) == 0UL));
}

// Reads the associated network device name for the given GID index from sysfs.
static std::string readGidNdev(const std::string &device_name, uint8_t port,
                               int gid_index) {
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

static inline bool isOverlayNetwork(const std::string &ndev) {
    return ndev.find("flannel") == 0 || ndev.find("cni") == 0 ||
           ndev.find("calico") == 0 || ndev.find("vxlan") == 0 ||
           ndev.find("docker") == 0 || ndev == "tunl0";
}

static inline bool isOverlayIPv4(const struct in6_addr *addr) {
    if (!ipv6_addr_v4mapped(addr)) return false;

    uint32_t ipv4 = ntohl(addr->s6_addr32[3]);
    uint8_t octet1 = (ipv4 >> 24) & 0xFF;
    uint8_t octet2 = (ipv4 >> 16) & 0xFF;

    if (octet1 == 10) return true;
    if (octet1 == 172 && octet2 >= 16 && octet2 <= 31) return true;
    if (octet1 == 100 && octet2 >= 64 && octet2 <= 127) return true;
    return false;
}

static inline bool isLinkLocalIpv6(const struct in6_addr *addr) {
    return IN6_IS_ADDR_LINKLOCAL(addr);
}

static const char *GidNetworkStateToString(GidNetworkState state) {
    switch (state) {
        case GidNetworkState::GID_WITH_NETWORK:
            return "with network device";
        case GidNetworkState::GID_WITHOUT_NETWORK:
            return "without network device";
        case GidNetworkState::GID_NOT_FOUND:
            return "not found";
    }
    return "unknown";
}

static GidNetworkState autoGidStateFromSelection(
    const AutoGidSelection &selection) {
    switch (selection.candidate_class) {
        case AutoGidCandidateClass::kNetworkRoutable:
        case AutoGidCandidateClass::kNetworkPrivateV4:
        case AutoGidCandidateClass::kNetworkDegraded:
            return GidNetworkState::GID_WITH_NETWORK;
        case AutoGidCandidateClass::kNoNetworkRoutable:
        case AutoGidCandidateClass::kNoNetworkPrivateV4:
        case AutoGidCandidateClass::kNoNetworkDegraded:
        case AutoGidCandidateClass::kFallbackNonzero:
            return GidNetworkState::GID_WITHOUT_NETWORK;
    }
    return GidNetworkState::GID_NOT_FOUND;
}

static std::vector<AutoGidCandidate> queryGidCandidates(
    const std::string &device_name, ibv_context *context,
    const ibv_port_attr &port_attr, uint8_t port) {
    std::vector<AutoGidCandidate> candidates;
    candidates.reserve(port_attr.gid_tbl_len);

    for (int i = 0; i < port_attr.gid_tbl_len; i++) {
        AutoGidCandidate candidate;
        candidate.gid_index = i;

        struct ibv_gid_entry gid_entry;
        if (ibv_query_gid_ex(context, port, i, &gid_entry, 0)) {
            candidate.query_succeeded = false;
            candidates.push_back(candidate);
            continue;
        }

        const auto *gid_addr =
            reinterpret_cast<const struct in6_addr *>(gid_entry.gid.raw);
        std::string ndev = readGidNdev(device_name, port, i);
        candidate.gid = gidBytesToString(gid_entry.gid.raw);
        candidate.gid_type = gid_entry.gid_type;
        candidate.has_network_device = !ndev.empty();
        candidate.is_ipv4_mapped = ipv6_addr_v4mapped(gid_addr);
        candidate.is_link_local_ipv6 = isLinkLocalIpv6(gid_addr);
        candidate.is_overlay_network =
            candidate.has_network_device && isOverlayNetwork(ndev);
        candidate.is_overlay_ipv4 =
            candidate.is_ipv4_mapped && isOverlayIPv4(gid_addr);
        candidate.is_null_gid = isNullGid(&gid_entry.gid);
        candidates.push_back(candidate);
    }

    return candidates;
}

GidNetworkState RdmaContext::findBestGidIndex(const std::string &device_name,
                                              struct ibv_context *context,
                                              ibv_port_attr &port_attr,
                                              uint8_t port, int &gid_index) {
    gid_index = -1;
    auto candidates = queryGidCandidates(device_name, context, port_attr, port);
    auto selection = selectBestAutoGidCandidate(candidates);
    if (!selection.has_value()) {
        return GidNetworkState::GID_NOT_FOUND;
    }

    gid_index = selection->gid_index;
    VLOG(1) << "Selected auto GID[" << gid_index << "] on " << device_name
            << " with class "
            << autoGidCandidateClassToString(selection->candidate_class);
    return autoGidStateFromSelection(*selection);
}

std::vector<AutoGidCandidate> RdmaContext::queryAutoGidCandidates() const {
    ibv_context *verbs_context = nullptr;
    uint8_t port = 0;
    {
        std::lock_guard<std::mutex> guard(gid_lock_);
        verbs_context = context_;
        port = port_;
    }
    if (!verbs_context) return {};

    ibv_port_attr port_attr;
    if (ibv_query_port(verbs_context, port, &port_attr)) return {};

    return queryGidCandidates(device_name_, verbs_context, port_attr, port);
}

PeerAutoGidSelection RdmaContext::preparePeerGidSelection(
    const std::string &peer_nic_path, std::string_view auto_gid_reprobe_from) {
    std::lock_guard<std::mutex> reprobe_guard(gid_reprobe_lock_);
    const std::string &peer = peer_nic_path;
    auto context_default = gidSelection();
    AutoGidSelection default_selection{context_default.gid_index,
                                       context_default.gid};
    if (!peer_auto_gid_states_.needsCandidateScan(peer, default_selection,
                                                  auto_gid_reprobe_from)) {
        return peer_auto_gid_states_.prepare(peer, default_selection);
    }
    auto candidates = rankAutoGidCandidates(queryAutoGidCandidates());
    return peer_auto_gid_states_.prepare(peer, default_selection, candidates,
                                         auto_gid_reprobe_from);
}

void RdmaContext::requestPeerGidAdvance(const std::string &peer_nic_path) {
    auto context_default = gidSelection();
    peer_auto_gid_states_.requestAdvance(
        peer_nic_path, {context_default.gid_index, context_default.gid});
}

AutoGidDataPathAction RdmaContext::recordAutoGidCompletion(
    const std::string &peer_nic_path, const AutoGidDataPathAttempt &attempt,
    bool success) {
    return peer_auto_gid_states_.recordCompletion(peer_nic_path, attempt,
                                                  success);
}

void RdmaContext::rememberPeerAdvertisedGid(const std::string &peer_nic_path,
                                            std::string_view peer_gid) {
    peer_auto_gid_states_.rememberPeerAdvertisedGid(peer_nic_path, peer_gid);
}

GidRefreshResult RdmaContext::refreshCurrentGid(std::string *previous_gid,
                                                std::string *next_gid) {
    std::unique_lock<std::mutex> reprobe_guard(gid_reprobe_lock_);
    auto current = gidSelection();
    ibv_context *verbs_context = context_;
    if (!verbs_context) return GidRefreshResult::FAILED;
    int next_gid_index = current.gid_index;
    std::vector<AutoGidSelection> candidates;
    if (auto_gid_selection_enabled_) {
        candidates = rankAutoGidCandidates(queryAutoGidCandidates());
        if (candidates.empty()) {
            LOG(WARNING) << "No suitable GID found while refreshing "
                         << device_name_ << "/" << static_cast<int>(port_);
            return GidRefreshResult::FAILED;
        }
        next_gid_index = candidates.front().gid_index;
    }

    ibv_gid new_gid = {};
    if (ibv_query_gid(verbs_context, port_, next_gid_index, &new_gid) ||
        isNullGid(&new_gid)) {
        return GidRefreshResult::FAILED;
    }
    const std::string next_gid_string = gidBytesToString(new_gid.raw);
    const bool changed =
        next_gid_index != current.gid_index || next_gid_string != current.gid;
    if (changed) {
        int ret = 0;
        if (dc_context_) {
            ret = dc_context_->refreshLocalDct(next_gid_index, new_gid);
            if (ret) {
                LOG(ERROR) << "Failed to refresh local DCT for " << device_name_
                           << ": " << ret;
                return GidRefreshResult::FAILED;
            }
            ret = engine_.refreshLocalDeviceDesc(
                device_name_, lid_, next_gid_string, dc_context_->dctNum(),
                dc_context_->dcKey());
        } else {
            ret = engine_.refreshLocalDeviceDesc(device_name_, lid_,
                                                 next_gid_string);
        }
        if (ret) {
            LOG(ERROR) << "Failed to refresh local device descriptor for "
                       << device_name_ << ": " << ret;
            return GidRefreshResult::FAILED;
        }
        std::lock_guard<std::mutex> guard(gid_lock_);
        gid_ = new_gid;
        gid_index_ = next_gid_index;
    }
    if (previous_gid) *previous_gid = current.gid;
    if (next_gid) *next_gid = next_gid_string;

    auto invalidated_peers =
        peer_auto_gid_states_.refreshCandidates(candidates);
    // Endpoint setup acquires its lifecycle lock before the reprobe lock.
    // Release the latter before retiring only invalid peer GID bindings.
    reprobe_guard.unlock();
    for (const auto &peer : invalidated_peers) {
        auto lifecycle_lock = lockEndpointLifecycle(peer);
        auto endpoint = findEndpoint(peer);
        if (!endpoint) continue;
        auto selected = peer_auto_gid_states_.prepare(
            peer, {next_gid_index, next_gid_string});
        auto token = endpoint->autoGidCompletionToken();
        if (!token.valid || token.selection_epoch != selected.selection_epoch)
            deleteEndpoint(peer);
    }
    return changed ? GidRefreshResult::CHANGED : GidRefreshResult::UNCHANGED;
}

int RdmaContext::queryPortState(ibv_port_state *state) const {
    if (!state || !context_) return -1;
    ibv_port_attr port_attr;
    if (ibv_query_port(context_, port_, &port_attr)) {
        PLOG(WARNING) << "Failed to query state of port "
                      << static_cast<int>(port_) << " on " << device_name_;
        return -1;
    }
    *state = port_attr.state;
    return 0;
}

int RdmaContext::openRdmaDevice(const std::string &device_name, uint8_t port,
                                int gid_index) {
    int num_devices = 0;
    struct ibv_context *context = nullptr;
    struct ibv_device **devices = ibv_get_device_list(&num_devices);
    if (!devices) {
        LOG(ERROR) << "ibv_get_device_list failed";
        return ERR_DEVICE_NOT_FOUND;
    }
    if (devices && num_devices <= 0) {
        LOG(ERROR) << "ibv_get_device_list failed";
        ibv_free_device_list(devices);
        return ERR_DEVICE_NOT_FOUND;
    }

    for (int i = 0; i < num_devices; ++i) {
        if (device_name != ibv_get_device_name(devices[i])) continue;

        context = ibv_open_device(devices[i]);
        if (!context) {
            LOG(ERROR) << "ibv_open_device(" << device_name << ") failed";
            ibv_free_device_list(devices);
            return ERR_CONTEXT;
        }

        ibv_port_attr attr;
        int ret = ibv_query_port(context, port, &attr);
        if (ret) {
            LOG(ERROR) << "Failed to query port " << static_cast<int>(port)
                       << " on " << device_name << ": " << strerror(ret);
            int close_ret = ibv_close_device(context);
            if (close_ret) {
                LOG(ERROR) << "ibv_close_device(" << device_name
                           << ") failed: " << strerror(close_ret);
            }
            ibv_free_device_list(devices);
            return ERR_CONTEXT;
        }

        if (attr.state != IBV_PORT_ACTIVE) {
            LOG(WARNING) << "Device " << device_name << " port not active";
            int close_ret = ibv_close_device(context);
            if (close_ret) {
                LOG(ERROR) << "ibv_close_device(" << device_name
                           << ") failed: " << strerror(close_ret);
            }
            ibv_free_device_list(devices);
            return ERR_CONTEXT;
        }

        ibv_device_attr device_attr;
        ret = ibv_query_device(context, &device_attr);
        if (ret) {
            LOG(WARNING) << "Failed to query attributes on " << device_name
                         << ": " << strerror(ret);
            int close_ret = ibv_close_device(context);
            if (close_ret) {
                LOG(ERROR) << "ibv_close_device(" << device_name
                           << ") failed: " << strerror(close_ret);
            }
            ibv_free_device_list(devices);
            return ERR_CONTEXT;
        }

#if defined(USE_MACA) || defined(USE_CUDA) || defined(USE_SUPA)
        // Verify DMA-BUF support against the GPU device(s) that the local
        // topology explicitly maps to this RNIC, rather than assuming the
        // verbs enumeration order matches GPU enumeration.
        // Validate DMA-BUF support for every GPU that can reach this RNIC,
        // not just GPUs listing it as preferred.  Runtime selection falls
        // back to avail_hca when a preferred NIC is disabled, so we must
        // validate both lists.
        if (!globalConfig().with_nvidia_peermem) {
            std::vector<int> mapped_gpu_devices;
            if (engine_.local_topology_) {
                const auto topology_matrix =
                    engine_.local_topology_->getMatrix();
                for (const auto &entry : topology_matrix) {
                    if (entry.first.rfind(GPU_PREFIX, 0) != 0) continue;
                    bool in_preferred =
                        std::find(entry.second.preferred_hca.begin(),
                                  entry.second.preferred_hca.end(),
                                  device_name) !=
                        entry.second.preferred_hca.end();
                    bool in_avail =
                        std::find(entry.second.avail_hca.begin(),
                                  entry.second.avail_hca.end(),
                                  device_name) != entry.second.avail_hca.end();
                    if (!in_preferred && !in_avail) continue;

                    try {
                        mapped_gpu_devices.push_back(
                            std::stoi(entry.first.substr(GPU_PREFIX.size())));
                    } catch (const std::exception &e) {
                        LOG(WARNING) << "Ignore malformed topology GPU entry "
                                     << entry.first << ": " << e.what();
                    }
                }
            }

            std::sort(mapped_gpu_devices.begin(), mapped_gpu_devices.end());
            mapped_gpu_devices.erase(std::unique(mapped_gpu_devices.begin(),
                                                 mapped_gpu_devices.end()),
                                     mapped_gpu_devices.end());

            if (mapped_gpu_devices.empty()) {
                LOG(INFO) << "No GPU device is explicitly mapped to RNIC "
                          << device_name
                          << "; skip DMA-BUF affinity validation";
            } else {
                // cuInit is process-global and idempotent; call it once before
                // the per-device loop, not per cuDeviceGet.
#if defined(USE_CUDA) || defined(USE_SUPA)
                CUresult result = MOONCAKE_CUDA_SYMBOL(cuInit)(0);
                if (result != CUDA_SUCCESS) {
                    LOG(ERROR) << "Failed to initialize CUDA driver for RNIC "
                               << device_name;
                    goto cleanup_context_and_devices;
                }
#endif
                for (int gpu_device : mapped_gpu_devices) {
                    CUdevice cuDevice;
                    CUresult result = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(
                        &cuDevice, gpu_device);
                    if (result != CUDA_SUCCESS) {
                        LOG(ERROR) << "Failed to query GPU device "
                                   << gpu_device << " for RNIC " << device_name;
                        goto cleanup_context_and_devices;
                    }
                    int dmaBufSupported;
                    result = MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
                        &dmaBufSupported, CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED,
                        cuDevice);
                    if (result != CUDA_SUCCESS) {
                        LOG(ERROR)
                            << "Failed to query GPU device attributes for "
                            << "GPU device " << gpu_device << " and RNIC "
                            << device_name;
                        goto cleanup_context_and_devices;
                    }
                    if (!dmaBufSupported) {
                        LOG(ERROR)
                            << "DMA BUF supported required for GPU RDMA "
                               "without "
                               "nvidia-peermem on GPU device "
                            << gpu_device << " mapped to RNIC " << device_name;
                        goto cleanup_context_and_devices;
                    }
                }
            }
        }  // !globalConfig().with_nvidia_peermem
#endif

        ibv_port_attr port_attr;
        ret = ibv_query_port(context, port, &port_attr);
        if (ret) {
            LOG(WARNING) << "Failed to query port attributes on " << device_name
                         << "/" << static_cast<int>(port) << ": "
                         << strerror(ret);
            int close_ret = ibv_close_device(context);
            if (close_ret) {
                LOG(ERROR) << "ibv_close_device(" << device_name
                           << ") failed: " << strerror(close_ret);
            }
            ibv_free_device_list(devices);
            return ERR_CONTEXT;
        }

        updateGlobalConfig(device_attr);
        supports_rdma_atomic_ = device_attr.atomic_cap != IBV_ATOMIC_NONE;
        {
            // Scoped so the gotos to cleanup_context_and_devices below do not
            // jump past this initialization.
            const auto &config = globalConfig();
            max_qp_rd_atom_ = resolveRdAtomicDepth(config.max_dest_rd_atomic,
                                                   device_attr.max_qp_rd_atom);
            max_qp_init_rd_atom_ = resolveRdAtomicDepth(
                config.max_rd_atomic, device_attr.max_qp_init_rd_atom);
            if (config.max_rd_atomic > 0 || config.max_dest_rd_atomic > 0) {
                LOG(INFO) << "Device " << device_name
                          << " RD-atomic depth: max_rd_atomic="
                          << max_qp_init_rd_atom_
                          << " (MC_MAX_RD_ATOMIC=" << config.max_rd_atomic
                          << ", device max_qp_init_rd_atom="
                          << device_attr.max_qp_init_rd_atom
                          << "), max_dest_rd_atomic=" << max_qp_rd_atom_
                          << " (MC_MAX_DEST_RD_ATOMIC="
                          << config.max_dest_rd_atomic
                          << ", device max_qp_rd_atom="
                          << device_attr.max_qp_rd_atom << ")";
            }
        }
        if (!supports_rdma_atomic_) {
            LOG(INFO) << "RNIC " << device_name
                      << " reports no RDMA atomic; data QPs will not request "
                         "IBV_ACCESS_REMOTE_ATOMIC";
        }
        if (clampRdAtomicDepth(device_attr.max_qp_rd_atom) <
                kIdealRdAtomicDepth ||
            clampRdAtomicDepth(device_attr.max_qp_init_rd_atom) <
                kIdealRdAtomicDepth) {
            LOG(WARNING)
                << "Device " << device_name
                << " advertises a reduced RD-atomic depth: max_qp_rd_atom="
                << device_attr.max_qp_rd_atom
                << ", max_qp_init_rd_atom=" << device_attr.max_qp_init_rd_atom
                << "; QPs on this NIC will use max_dest_rd_atomic="
                << max_qp_rd_atom_ << ", max_rd_atomic=" << max_qp_init_rd_atom_
                << " instead of the default " << kIdealRdAtomicDepth;
        }
        GidNetworkState gid_state;
        auto_gid_selection_enabled_ = gid_index < 0;
        if (gid_index < 0) {
            int found_gid_index = -1;
            gid_state = findBestGidIndex(device_name, context, port_attr, port,
                                         found_gid_index);
            if (gid_state != GidNetworkState::GID_NOT_FOUND) {
                LOG(INFO) << "Find best gid index: " << found_gid_index
                          << " on " << device_name << "/"
                          << static_cast<int>(port) << " (network state: "
                          << GidNetworkStateToString(gid_state) << ")";
                gid_index = found_gid_index;
            } else {
                LOG(WARNING) << "No suitable GID found on " << device_name
                             << "/" << static_cast<int>(port);
                goto cleanup_context_and_devices;
            }
        } else {
            // Also check network state for user-specified GID
            bool has_ndev = !readGidNdev(device_name, port, gid_index).empty();
            if (!has_ndev) {
                LOG(WARNING)
                    << "User-specified GID index " << gid_index << " on "
                    << device_name << "/" << static_cast<int>(port)
                    << " has no associated network device, "
                    << "may not be optimal for RDMA operations";
            }
            LOG(INFO) << "Using user-specified GID index: " << gid_index
                      << " on " << device_name << "/" << static_cast<int>(port)
                      << " (" << (has_ndev ? "with" : "without")
                      << " network device)";
        }

        // Continue with GID validation
        ret = ibv_query_gid(context, port, gid_index, &gid_);
        if (ret) {
            LOG(ERROR) << "Failed to query GID " << gid_index << " on "
                       << device_name << "/" << static_cast<int>(port) << ": "
                       << strerror(ret);
            goto cleanup_context_and_devices;
        }

#ifndef CONFIG_SKIP_NULL_GID_CHECK
        if (isNullGid(&gid_)) {
            LOG(WARNING) << "GID is NULL, please check your GID index by "
                            "specifying MC_GID_INDEX";
            goto cleanup_context_and_devices;
        }
#endif  // CONFIG_SKIP_NULL_GID_CHECK

        // All checks passed, assign member variables
        context_ = context;
        port_ = port;
#ifdef USE_SHCA
        lid_ = u17_to_32(attr.lid);
#else
        lid_ = attr.lid;
#endif
        active_mtu_ = attr.active_mtu;
        active_speed_ = attr.active_speed;
#ifdef HAVE_IBV_ACTIVE_SPEED_EX
        // XDR (encoding 256) overflows the uint8_t field above, which then
        // reads 0; the extended field carries it on rdma-core builds that
        // have one.
        if (attr.active_speed_ex) active_speed_ = attr.active_speed_ex;
#endif
        active_width_ = attr.active_width;
        {
            std::lock_guard<std::mutex> guard(gid_lock_);
            gid_index_ = gid_index;
        }

        ibv_free_device_list(devices);
        return 0;

    cleanup_context_and_devices: {
        int close_ret = ibv_close_device(context);
        if (close_ret) {
            LOG(ERROR) << "ibv_close_device(" << device_name
                       << ") failed: " << strerror(close_ret);
        }
    }
        ibv_free_device_list(devices);
        return ERR_CONTEXT;
    }

    ibv_free_device_list(devices);
    LOG(ERROR) << "No matched device found: " << device_name;
    return ERR_DEVICE_NOT_FOUND;
}

int RdmaContext::joinNonblockingPollList(int event_fd, int data_fd) {
    epoll_event event;
    memset(&event, 0, sizeof(epoll_event));

    int flags = fcntl(data_fd, F_GETFL, 0);
    if (flags == -1) {
        PLOG(ERROR) << "Failed to get file descriptor flags";
        return ERR_CONTEXT;
    }
    if (fcntl(data_fd, F_SETFL, flags | O_NONBLOCK) == -1) {
        PLOG(ERROR) << "Failed to set file descriptor nonblocking";
        return ERR_CONTEXT;
    }

    event.events = EPOLLIN | EPOLLET;
    event.data.fd = data_fd;
    if (epoll_ctl(event_fd, EPOLL_CTL_ADD, event.data.fd, &event)) {
        PLOG(ERROR) << "Failed to register file descriptor to epoll";
        return ERR_CONTEXT;
    }

    return 0;
}

int RdmaContext::poll(int num_entries, ibv_wc *wc, int cq_index) {
    int nr_poll = ibv_poll_cq(cq_list_[cq_index].native, num_entries, wc);
    if (nr_poll < 0) {
        LOG(ERROR) << "Failed to poll CQ " << cq_index << " of device "
                   << device_name_;
        return ERR_CONTEXT;
    }
    return nr_poll;
}

int RdmaContext::submitPostSend(
    const std::vector<Transport::Slice *> &slice_list,
    LastPeerDevice *last_peer) {
    return worker_pool_->submitPostSend(slice_list, last_peer);
}

void RdmaContext::trackPostedSlices(
    const std::vector<Transport::Slice *> &slice_list, size_t first,
    size_t count) {
    worker_pool_->trackPostedSlices(slice_list, first, count);
}

void RdmaContext::untrackPostedSlices(
    const std::vector<Transport::Slice *> &slice_list, size_t first,
    size_t count) {
    worker_pool_->untrackPostedSlices(slice_list, first, count);
}
}  // namespace mooncake
