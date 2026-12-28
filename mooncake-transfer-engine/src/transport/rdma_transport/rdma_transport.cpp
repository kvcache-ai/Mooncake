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

#include "transport/rdma_transport/rdma_transport.h"

#include <glog/logging.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iterator>
#include <memory>
#include <numeric>
#include <set>
#include <thread>
#include <unordered_map>
#include <utility>

#include <dlfcn.h>

#include "buffer_range_index.h"
#include "common.h"
#include "config.h"
#include "cuda_alike.h"
#include "hip_device_guard.h"
#include "memory_location.h"
#include "topology.h"
#include "transport/batch_registration.h"
#include "transport/rdma_transport/rdma_batch_cache.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_endpoint.h"
#include "transport/rdma_transport/rdma_slice_pool.h"

#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
#include "transport/hylink_transport/hylink_transport.h"
#endif

namespace mooncake {

RdmaSlicePool &RdmaSlicePool::get() {
    thread_local RdmaSlicePool pool;
    return pool;
}

namespace {

// Mirrors the ownership test the submit path already uses (see the
// buffer.protocol checks below): descs published by this transport, plus
// legacy descs with no protocol field. Without this, RDMA's removal can
// erase a same-address desc belonging to HIP/nvlink, which now filter.
bool isOwnRdmaDesc(const TransferMetadata::BufferDesc &desc) {
#ifdef ENABLE_MULTI_PROTOCOL
    return desc.protocol.empty() || desc.protocol == "rdma";
#else
    return desc.shm_name.empty();
#endif
}

}  // namespace

static bool MCIbRelaxedOrderingEnabled = false;
static int MCIbRelaxedOrderingMode = 2;

static std::string resolveBufferLocation(
    const TransferMetadata::BufferDesc &buffer, uint64_t offset) {
    std::string location = buffer.name;
    SegmentsLocationInfo seg_info;
    if (parseSegmentsLocation(buffer.name, seg_info)) {
        location = resolveSegmentsLocation(seg_info, buffer.length,
                                           offset - buffer.addr);
    }
    return location;
}

int RdmaTransport::selectDestinationNic(SegmentDesc *peer, uint64_t offset,
                                        size_t length, std::string_view &nic,
                                        int &buffer_id, int &device_id,
                                        int hint_buffer_id,
                                        int hint_device_id) {
    nic = {};
    const int rc = selectDevice(peer, offset, length, buffer_id, device_id, 0,
                                hint_buffer_id, hint_device_id);
    if (rc) return rc;
    const auto &hcas = peer->topology.getHcaList();
    if (peer->buffers[buffer_id].name.starts_with(GPU_PREFIX) &&
        static_cast<size_t>(device_id) < hcas.size())
        nic = hcas[device_id];
    return 0;
}

// The last-hit shortcut and the index lookup both assume the MR covering an
// address is unique; only then do they answer what a first-match scan would.
// Descriptors with overlapping MRs, or whose index is out of sync with
// `buffers`, keep the plain scan, which is first-match by construction.
static const BufferRangeIndex *uniqueCoverageIndex(
    const TransferMetadata::SegmentDesc *desc) {
    if (!desc) return nullptr;
    const BufferRangeIndex &index = desc->buffer_range_index;
    if (index.size() != desc->buffers.size() || index.overlaps())
        return nullptr;
    return &index;
}

// Calculate remaining bytes in buffer for 'address'. 'last_buffer_idx' carries
// the previous hit across slices of one request and across consecutive
// requests in the same MR; -1 means no hit yet.
static uint64_t bytesUntilBufferEnd(
    const TransferMetadata::SegmentDesc *segment_desc, uint64_t address,
    bool require_remote_key, int *last_buffer_idx = nullptr) {
    if (!segment_desc || segment_desc->buffers.empty()) return 0;
    const auto &buffers = segment_desc->buffers;

    auto is_valid_buffer = [&](int i) {
        if (i < 0 || static_cast<size_t>(i) >= buffers.size()) return false;
        const auto &buffer = buffers[static_cast<size_t>(i)];
#ifdef ENABLE_MULTI_PROTOCOL
        if (!buffer.protocol.empty() && buffer.protocol != "rdma") return false;
#endif
        if (require_remote_key ? buffer.rkey.empty() : buffer.lkey.empty())
            return false;
        return bufferCoversPoint(buffer.addr, buffer.length, address);
    };

    auto remaining_in = [&](int i) {
        const auto &buffer = buffers[static_cast<size_t>(i)];
        return buffer.length - (address - buffer.addr);
    };

    if (const BufferRangeIndex *index = uniqueCoverageIndex(segment_desc)) {
        if (last_buffer_idx && is_valid_buffer(*last_buffer_idx))
            return remaining_in(*last_buffer_idx);
        const int found = index->findCovering(address, 0);
        if (!is_valid_buffer(found)) return 0;
        if (last_buffer_idx) *last_buffer_idx = found;
        return remaining_in(found);
    }

    uint64_t max_remaining = 0;
    for (int i = 0; i < static_cast<int>(buffers.size()); ++i) {
        if (!is_valid_buffer(i)) continue;
        const uint64_t remaining = remaining_in(i);
        if (remaining > max_remaining) {
            max_remaining = remaining;
            if (last_buffer_idx) *last_buffer_idx = i;
        }
    }
    return max_remaining;
}

// Calculate slice length capped at MR boundary to avoid multi-MR WRs.
struct SliceLengthCalculator {
    const Transport::TransferRequest &request;
    size_t block_size;
    size_t fragment_size;
    const TransferMetadata::SegmentDesc *local_desc;
    const TransferMetadata::SegmentDesc *target_desc;
    // Last-hit MR per side. The caller owns the storage so a hit survives
    // across the consecutive requests that share an MR.
    int *src_buffer_idx;
    int *tgt_buffer_idx;
    // True when the caller already verified a single local MR covers the
    // entire request range, so source-side MR boundary clamping is redundant.
    bool src_range_covered = false;

    inline size_t calculate(uint64_t offset) {
        const size_t remaining = request.length - offset;
        size_t slice_length =
            remaining <= block_size + fragment_size ? remaining : block_size;

        if (!src_range_covered) {
            const uint64_t src_rem = bytesUntilBufferEnd(
                local_desc, reinterpret_cast<uint64_t>(request.source) + offset,
                false, src_buffer_idx);
            if (src_rem > 0)
                slice_length = std::min<uint64_t>(slice_length, src_rem);
        }

        const uint64_t tgt_rem = bytesUntilBufferEnd(
            target_desc, request.target_offset + offset, true, tgt_buffer_idx);
        if (tgt_rem > 0)
            slice_length = std::min<uint64_t>(slice_length, tgt_rem);

        return slice_length;
    }
};

// Mode definition for MC_IB_PCI_RELAXED_ORDERING env.
// 0 - disabled, 1 - enabled if supported (default), 2 - auto (same as 1 today).
static int getIbRelaxedOrderingMode() {
    int val = globalConfig().ib_pci_relaxed_ordering_mode;
    if (val < 0 || val > 2) {
        return 2;
    }
    return val;
}

// Determine whether RELAXED_ORDERING is enabled and possible
// This function checks for ibv_reg_mr_iova2 symbol which is available
// in IBVERBS_1.8 and above. The feature is only supported in IBVERBS_1.8+.
bool has_ibv_reg_mr_iova2(void) {
    void *sym = dlsym(RTLD_DEFAULT, "ibv_reg_mr_iova2");
    return sym != NULL;
}

static void deregKfdPinAnchor(ibv_mr *mr) {
    int ret = ibv_dereg_mr(mr);
    if (ret)
        LOG(WARNING) << "Failed to release KFD pin anchor: " << strerror(ret);
}

#ifdef USE_HIP_DMABUF
// Whether HIP allocations get a KFD pin anchor. Process-wide: it depends on
// the amdgpu driver and on whether any NIC takes a peer-memory MR.
enum KfdPinAnchorState { kKfdPinUnprobed, kKfdPinAnchor, kKfdPinNoAnchor };

static std::atomic<KfdPinAnchorState> &kfdPinAnchorState() {
    static std::atomic<KfdPinAnchorState> state{
        globalConfig().hip_kfd_pin_fix == HipKfdPinFix::OFF ? kKfdPinNoAnchor
        : globalConfig().hip_kfd_pin_fix == HipKfdPinFix::FORCE
            ? kKfdPinAnchor
            : kKfdPinUnprobed};
    return state;
}

static constexpr size_t kKfdPinProbeBytes = 64ull << 20;

// Pins one page of a private, never-pinned allocation through dma-buf: a fixed
// driver keeps KFD free VRAM flat, one that charges dma-buf pins twice drops it
// by the whole allocation. A caller's buffer cannot serve, as it may already
// be pinned or exceed the free VRAM that hipMemGetInfo clamps at 0. Anything
// else, e.g. a concurrent allocation, leaves the decision to the next
// registration.
static KfdPinAnchorState probeKfdPin(ibv_pd *pd, int device) {
    HipDeviceGuard guard(device);
    void *buf = nullptr;
    if (!guard.set_ok() || hipMalloc(&buf, kKfdPinProbeBytes) != hipSuccess) {
        (void)hipGetLastError();
        LOG(WARNING) << "KFD pin probe: cannot allocate its "
                     << (kKfdPinProbeBytes >> 20) << " MiB on GPU " << device
                     << "; probing again at the next registration";
        return kKfdPinUnprobed;
    }
    DmabufExport exp;
    const int64_t size = kKfdPinProbeBytes;
    int64_t drop = 0;
    KfdPinAnchorState result = kKfdPinUnprobed;
    if (RdmaContext::exportDmabuf(buf, kKfdPinProbeBytes, exp) == 0 &&
        exp.method == DmabufExport::Method::kDmabufReg) {
        for (int attempt = 0; attempt < 3 && result == kKfdPinUnprobed;
             ++attempt) {
            size_t before = 0, after = 0, total = 0;
            if (hipMemGetInfo(&before, &total) != hipSuccess ||
                before < kKfdPinProbeBytes)
                break;
            ibv_mr *mr = ibv_reg_dmabuf_mr(pd, exp.offset, getpagesize(),
                                           reinterpret_cast<uintptr_t>(buf),
                                           exp.fd, IBV_ACCESS_LOCAL_WRITE);
            if (!mr) break;
            const bool measured = hipMemGetInfo(&after, &total) == hipSuccess;
            if (int ret = ibv_dereg_mr(mr)) {
                LOG(WARNING) << "Failed to deregister KFD pin probe MR: "
                             << strerror(ret);
                break;
            }
            if (!measured) break;
            drop = (int64_t)before - (int64_t)after;
            if (std::llabs(drop) < size / 4)
                result = kKfdPinNoAnchor;
            else if (std::llabs(drop - size) < size / 4)
                result = kKfdPinAnchor;
        }
    }
    RdmaContext::closeDmabufExport(exp);
    (void)hipFree(buf);
    LOG(INFO) << "KFD pin probe: a dma-buf pin of a private " << (size >> 20)
              << " MiB allocation lowered KFD free VRAM by " << drop / (1 << 20)
              << " MiB; "
              << (result == kKfdPinAnchor ? "holding one peer-memory pin per "
                                            "registered allocation"
                  : result == kKfdPinNoAnchor
                      ? "the driver counts it once, no anchor needed"
                      : "inconclusive, probing again at the next registration");
    return result;
}
#endif

RdmaTransport::RdmaTransport() {
    MCIbRelaxedOrderingMode = getIbRelaxedOrderingMode();
    if (MCIbRelaxedOrderingMode == 0) {
        LOG(INFO) << "[RDMA] Relaxed ordering disabled via "
                  << "MC_IB_PCI_RELAXED_ORDERING=0. "
                  << "Falling back to strict ordering.";
        MCIbRelaxedOrderingEnabled = false;
        return;
    }

    MCIbRelaxedOrderingEnabled = has_ibv_reg_mr_iova2();
    if (MCIbRelaxedOrderingEnabled) {
        LOG(INFO) << "[RDMA] Relaxed ordering is supported on this host; "
                     "IBV_ACCESS_RELAXED_ORDERING will be requested for "
                     "registered memory regions.";
    } else {
        LOG(INFO) << "[RDMA] Relaxed ordering is NOT supported ("
                  << "ibv_reg_mr_iova2 missing or unavailable). "
                  << "Falling back to strict ordering.";
    }
}

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
void RdmaTransport::recordClassicCongestionControlMode(
    adaptive_congestion_control::Mode mode) {
    const auto next_mode = static_cast<ClassicCongestionControlMode>(mode);
    auto current =
        classic_congestion_control_mode_.load(std::memory_order_acquire);
    while (current == ClassicCongestionControlMode::kUninitialized) {
        if (classic_congestion_control_mode_.compare_exchange_weak(
                current, next_mode, std::memory_order_acq_rel,
                std::memory_order_acquire))
            return;
    }
    if (current != next_mode)
        classic_congestion_control_mode_.store(
            ClassicCongestionControlMode::kConflict, std::memory_order_release);
}
#endif

RdmaTransport::~RdmaTransport() {
    stopNotifyWorker();
    if (notify_wakeup_fd_ >= 0) close(notify_wakeup_fd_);
#ifdef CONFIG_USE_BATCH_DESC_SET
    for (auto &entry : batch_desc_set_) delete entry.second;
    batch_desc_set_.clear();
#endif
    metadata_->removeSegmentDesc(local_server_name_);
    batch_desc_set_.clear();
    for (auto &[_, anchor] : kfd_pin_anchors_) deregKfdPinAnchor(anchor.mr);
    kfd_pin_anchors_.clear();
    kfd_pin_anchor_of_buffer_.clear();
    context_list_.clear();
}

int RdmaTransport::install(std::string &local_server_name,
                           std::shared_ptr<TransferMetadata> meta,
                           std::shared_ptr<Topology> topo) {
    if (topo == nullptr) {
        LOG(ERROR) << "RdmaTransport: missing topology";
        return ERR_INVALID_ARGUMENT;
    }

    metadata_ = meta;
    local_server_name_ = local_server_name;
    local_topology_ = topo;

    // In dual-NIC environments (e.g. separate TCP and RDMA interfaces),
    // MC_RDMA_BIND_ADDRESS allows NIC paths to use an RDMA-reachable IP
    // while local_server_name_ keeps the TCP-reachable address for P2P.
    const char *rdma_bind_addr = std::getenv("MC_RDMA_BIND_ADDRESS");
    if (rdma_bind_addr && rdma_bind_addr[0] != '\0') {
        auto [host_name, port] = parseHostNameWithPort(local_server_name);
        rdma_server_name_ =
            std::string(rdma_bind_addr) + ":" + std::to_string(port);
        LOG(INFO) << "RdmaTransport: using RDMA bind address "
                  << rdma_server_name_
                  << " (TCP address: " << local_server_name_ << ")";
    } else {
        rdma_server_name_ = local_server_name_;
    }

    auto ret = initializeRdmaResources();
    if (ret) {
        LOG(ERROR) << "RdmaTransport: cannot initialize RDMA resources";
        return ret;
    }

    ret = allocateLocalSegmentID();
    if (ret) {
        LOG(ERROR) << "Transfer engine cannot be initialized: cannot "
                      "allocate local segment";
        return ret;
    }

    ret = startHandshakeDaemon(local_server_name);
    if (ret) {
        LOG(ERROR) << "RdmaTransport: cannot start handshake daemon";
        return ret;
    }

    ret = metadata_->updateLocalSegmentDesc();
    if (ret) {
        LOG(ERROR) << "RdmaTransport: cannot publish segments";
        return ret;
    }

    if (std::any_of(context_list_.begin(), context_list_.end(),
                    [](const auto &context) {
                        return context->nativeNotifyEnabled();
                    })) {
        // Without it the worker stops when its wait times out.
        notify_wakeup_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        notify_running_.store(true, std::memory_order_release);
        notify_worker_ = std::thread(&RdmaTransport::notifyWorkerThread, this);
    }
    return 0;
}

void RdmaTransport::stopNotifyWorker() {
    notify_running_.store(false, std::memory_order_release);
    const uint64_t one = 1;
    if (notify_wakeup_fd_ >= 0 &&
        write(notify_wakeup_fd_, &one, sizeof(one)) < 0)
        PLOG(WARNING) << "Failed to wake the notification worker";
    if (notify_worker_.joinable()) notify_worker_.join();
}

bool RdmaTransport::waitForNotifyEvents(pollfd *fds, size_t count) {
    const int ready = poll(fds, count, kNotifyWaitTimeoutMs);
    // A signal only ends this wait early.
    if (ready < 0) return errno == EINTR;
    for (size_t i = 0; ready && i < count; ++i)
        if (fds[i].revents & ~POLLIN) return false;
    return true;
}

void RdmaTransport::notifyWorkerThread() {
    std::vector<RdmaContext *> contexts;
    std::vector<pollfd> fds{{notify_wakeup_fd_, POLLIN, 0}};
    bool event_wait = true;
    for (const auto &context : context_list_) {
        if (!context->nativeNotifyEnabled()) continue;
        contexts.push_back(context.get());
        // Without a channel on every context the worker polls, as before.
        auto *channel = context->notifyChannel();
        event_wait = event_wait && channel;
        if (channel) fds.push_back({channel->fd, POLLIN, 0});
    }
    bool armed = false;
    // Starts asleep: the window opens with the first completion.
    auto last_completion = std::chrono::steady_clock::now() - kNotifyPollWindow;
    while (notify_running_.load(std::memory_order_acquire)) {
        int completed = 0;
        for (auto *context : contexts)
            completed += std::max(0, context->pollNotificationCq());
        const auto now = std::chrono::steady_clock::now();
        if (completed) {
            last_completion = now;
            armed = false;
        } else if (!event_wait || now - last_completion < kNotifyPollWindow) {
            std::this_thread::sleep_for(std::chrono::microseconds(10));
        } else {
            bool ok = true;
            if (!armed) {
                // The loop polls once more before it sleeps: a completion
                // queued before its CQ was armed raises no event.
                for (auto *context : contexts)
                    ok &= context->armNotificationCq();
            } else {
                ok = waitForNotifyEvents(fds.data(), fds.size());
            }
            armed = !armed;
            if (!ok) {
                // A CQ that cannot be armed, or a wait that failed.
                LOG(WARNING) << "RDMA notification worker cannot wait for CQ "
                                "events and polls";
                event_wait = false;
            }
        }
    }
}

int RdmaTransport::preTouchMemory(void *addr, size_t length,
                                  size_t context_index) {
    if (context_index >= context_list_.size()) {
        // At least one context is required for pre-touch.
        return 0;
    }

    const auto hwc = std::thread::hardware_concurrency();
    size_t num_threads = hwc > 64 ? 16 : std::min(hwc, 8u);
    if (length > (size_t)globalConfig().max_mr_size) {
        length = (size_t)globalConfig().max_mr_size;
    }

    const size_t page_size = detectBufferPageSize(addr);
    const size_t page_count = length / page_size;
    if (page_count == 0) {
        return 0;
    }
    num_threads = std::min(num_threads, page_count);
    const size_t pages_per_thread = page_count / num_threads;
    const size_t extra_pages = page_count % num_threads;
    size_t offset = 0;

    std::vector<std::thread> threads;
    threads.reserve(num_threads);
    std::vector<int> thread_results(num_threads, 0);

    for (size_t thread_i = 0; thread_i < num_threads; ++thread_i) {
        const size_t block_pages =
            pages_per_thread + (thread_i < extra_pages ? 1 : 0);
        size_t block_size = block_pages * page_size;
        if (thread_i + 1 == num_threads) {
            block_size += length % page_size;
        }
        void *block_addr = static_cast<char *>(addr) + offset;
        threads.emplace_back([this, thread_i, block_addr, block_size,
                              context_index, &thread_results]() {
            int ret = context_list_[context_index]->preTouchMemory(block_addr,
                                                                   block_size);
            thread_results[thread_i] = ret;
        });
        offset += block_size;
    }

    for (auto &thread : threads) {
        thread.join();
    }

    for (size_t i = 0; i < num_threads; ++i) {
        if (thread_results[i] != 0) {
            return thread_results[i];
        }
    }

    return 0;
}

bool RdmaTransport::hasPendingDereg(uint64_t addr) {
    std::lock_guard<std::mutex> lock(pending_cleanup_mutex_);
    return pending_dereg_.contains(addr);
}

std::optional<std::vector<uint64_t>> RdmaTransport::lookupPendingRepublish(
    uint64_t addr) {
    std::lock_guard<std::mutex> lock(pending_cleanup_mutex_);
    auto it = pending_republish_.find(addr);
    if (it == pending_republish_.end()) return std::nullopt;
    return it->second;
}

void RdmaTransport::markPendingDereg(uint64_t addr) {
    std::lock_guard<std::mutex> lock(pending_cleanup_mutex_);
    pending_republish_.erase(addr);
    pending_dereg_.insert(addr);
}

void RdmaTransport::markPendingRepublish(uint64_t addr,
                                         std::vector<uint64_t> keys) {
    std::lock_guard<std::mutex> lock(pending_cleanup_mutex_);
    pending_dereg_.erase(addr);
    pending_republish_[addr] = std::move(keys);
}

void RdmaTransport::clearPending(uint64_t addr) {
    std::lock_guard<std::mutex> lock(pending_cleanup_mutex_);
    pending_dereg_.erase(addr);
    pending_republish_.erase(addr);
}

int RdmaTransport::registerLocalMemory(void *addr, size_t length,
                                       const std::string &name,
                                       bool remote_accessible,
                                       bool update_metadata) {
    return registerLocalMemoryInternal(addr, length, name, remote_accessible,
                                       update_metadata, false);
}

int RdmaTransport::registerLocalMemoryInternal(void *addr, size_t length,
                                               const std::string &name,
                                               bool remote_accessible,
                                               bool update_metadata,
                                               bool force_sequential) {
#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
    // When HyLink is installed, device memory registration is delegated
    // to HyLink, which rejects allocations it cannot export.
    if (localSegmentHasHylink(metadata_) && isDtkDeviceMemory(addr)) {
        {
            std::lock_guard<std::mutex> lock(skipped_hylink_fabric_mutex_);
            skipped_hylink_fabric_addrs_.insert(
                reinterpret_cast<uint64_t>(addr));
        }
        if (globalConfig().trace) {
            LOG(INFO) << "RdmaTransport: skipping device memory " << addr
                      << " (owned by HyLink)";
        }
        return 0;
    }
#endif
    int access_rights = IBV_ACCESS_LOCAL_WRITE;
    if (remote_accessible)
        access_rights |= IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;
    if (MCIbRelaxedOrderingEnabled) {
        access_rights |= IBV_ACCESS_RELAXED_ORDERING;
    }

    std::string resolved_name = name;

    // The HCAs this buffer is registered on, as indices into context_list_.
    // By default every HCA. With MC_RDMA_NIC_SELECTION=local, GPU memory is
    // registered only on the HCAs the topology prefers for its GPU. Skipped
    // HCAs keep their slots in the published lkey/rkey arrays with zero keys,
    // which device selection already skips, so a device index still names the
    // same NIC in context_list_, the segment's devices and every key array.
    // Host memory (cpu:N, segments:..., or an unresolved "*") keeps every HCA:
    // a NUMA node's preferred set is not a GPU rail group.
    std::vector<size_t> registration_nics;
    bool narrowed = false;
    if (globalConfig().rdma_nic_selection == NicSelection::LOCAL) {
        std::string location = name;
        if (name == kWildcardLocation) {
            // For device memory this is a pointer-attribute query; it does not
            // depend on the pages having been touched.
            const auto entries = getMemoryLocation(addr, length, true);
            if (!entries.empty()) location = entries[0].location;
        }
        if (location.rfind(GPU_PREFIX, 0) == 0) {
            auto it = local_nic_map_.find(location);
            if (it == local_nic_map_.end()) {
                // Fail closed rather than silently registering on every HCA.
                LOG(ERROR) << "MC_RDMA_NIC_SELECTION=local: no opened "
                              "topology-preferred HCA for "
                           << location << " (buffer " << addr
                           << "); check the topology and device filters, or "
                              "set MC_RDMA_NIC_SELECTION=all";
                return ERR_DEVICE_NOT_FOUND;
            }
            registration_nics = it->second;
            narrowed = true;
        }
    }
    if (!narrowed) {
        registration_nics.resize(context_list_.size());
        std::iota(registration_nics.begin(), registration_nics.end(), 0);
    }

    // Export a single dma_buf fd for the whole buffer and import it into every
    // NIC's PD during each chunk's registration below (one dma_buf object
    // shared across NICs keeps a single BAR1 window for the buffer instead of
    // one per NIC). Host memory yields an empty export (plain ibv_reg_mr). The
    // fd must stay open across every registration that consumes it (each MR
    // takes its own reference), so it is closed once, on any return path, by
    // the RAII guard below.
    DmabufExport dmabuf_exp;
    if (!context_list_.empty()) {
        int eret = RdmaContext::exportDmabuf(addr, length, dmabuf_exp);
        if (eret != 0) {
            LOG(ERROR) << "Failed to export dma_buf for addr=" << addr;
            return eret;
        }
    }
    struct DmabufCloser {
        DmabufExport &exp;
        ~DmabufCloser() { RdmaContext::closeDmabufExport(exp); }
    } dmabuf_closer{dmabuf_exp};

    // Taken before the first dma-buf pin and dropped after any rollback below.
    struct KfdPinAnchorGuard {
        RdmaTransport *transport;
        void *addr;
        bool held;
        ~KfdPinAnchorGuard() {
            if (held) transport->releaseKfdPinAnchor(addr);
        }
    } kfd_pin_anchor{this, addr, acquireKfdPinAnchor(addr, dmabuf_exp)};

    // Mooncake#2017: ibv_reg_mr silently truncates a registration to the device
    // max_mr_size, but the metadata would still advertise the full BufferDesc
    // length, so any remote RDMA op past the boundary fails with
    // IBV_WC_REM_ACCESS_ERR (ionic CQE error 10). Split buffers larger than
    // max_mr_size into chunks of <= max_mr_size, register each as its own MR,
    // and publish one BufferDesc per chunk (the per-context rkey/lkey lookups
    // are address-range based, so each chunk gets the correct key).
    size_t chunk_limit = (size_t)globalConfig().max_mr_size;
    // Round the chunk limit down to the buffer's page size before splitting,
    // but ONLY for HugeTLB-backed buffers (page size larger than the base
    // page). A non-page-aligned effective max_mr_size (e.g. a hand-set
    // MC_MAX_MR_SIZE) would otherwise produce chunk boundaries that fall
    // inside a HugeTLB page. ibv_fork_init() then makes ibv_reg_mr()/pre-touch
    // run MADV_DONTFORK on that range, and the kernel refuses to split a
    // hugetlb VMA at a non-hugepage-aligned boundary, failing with EINVAL.
    // Aligning the limit down keeps every chunk (and thus every pre-touch
    // block) page-aligned. A limit smaller than one huge page cannot yield a
    // page-aligned chunk at all, so report the conflict instead of silently
    // registering an oversized or misaligned MR.
    //
    // Regular base pages (and THP, which reports the base page in
    // KernelPageSize) can be split at any boundary, so this alignment and the
    // rejection must NOT run for them: the kernel splits ordinary VMAs freely,
    // so a within-limit registration always succeeds on the hardware. Running
    // the round-down there would (a) falsely reject a registration when
    // MC_MAX_MR_SIZE is set below one base page and (b) force needless extra
    // chunking when the limit is not a page multiple. Gating on the page size
    // confines the fix to the HugeTLB case that actually needs it.
    //
    // Compare against the runtime base page size from sysconf(_SC_PAGESIZE)
    // rather than a hardcoded 4 KiB: on a larger-base-page platform (e.g. an
    // ARM64 kernel built with 64 KiB pages) every ordinary mapping reports that
    // base page in KernelPageSize, so a fixed 4 KiB threshold would misclassify
    // a regular buffer as HugeTLB and reintroduce the false rejection there.
    const size_t buffer_page_size = detectBufferPageSize(addr);
    static const size_t base_page_size =
        static_cast<size_t>(sysconf(_SC_PAGESIZE));
    if (chunk_limit > 0 && buffer_page_size > base_page_size) {
        const size_t aligned_limit =
            chunk_limit / buffer_page_size * buffer_page_size;
        if (aligned_limit == 0) {
            LOG(ERROR) << "Effective max_mr_size " << chunk_limit
                       << " is smaller than the HugeTLB page size "
                       << buffer_page_size
                       << "; cannot form a page-aligned MR chunk. Raise "
                          "MC_MAX_MR_SIZE to at least one huge page, or check "
                          "it against the device max_mr_size and the hugepage "
                          "configuration.";
            return ERR_INVALID_ARGUMENT;
        }
        chunk_limit = aligned_limit;
    }
    // Data Direct additionally requires a page-aligned IOVA, so
    // registerMemoryRegionInternal() expands each chunk's MR down to the
    // preceding page boundary. Reserve room for that prefix here so the
    // expanded MR still fits inside chunk_limit. Orthogonal to the HugeTLB
    // round-down above: that path only triggers for host memory, where
    // alignment stays 1, while Data Direct only applies to device memory,
    // whose mappings report the base page size.
    size_t alignment = 1;
#ifdef USE_CUDA
    if (dmabuf_exp.method == DmabufExport::Method::kDmabufReg &&
        globalConfig().rdma_data_direct) {
        alignment = getpagesize();
    }
#endif
    // HugeTLB host memory: ibv_fork_init() makes ibv_reg_mr() run
    // MADV_DONTFORK over the range it is handed, and the kernel refuses to
    // split a hugetlb VMA at a boundary inside a huge page, so a view of a
    // larger hugepage-backed mapping fails with EINVAL before reaching the
    // HCA. Such a view is retried widened to the enclosing huge pages — but
    // only after that EINVAL, so two disjoint views of one huge page still
    // register wherever ibv_reg_mr does not madvise (e.g.
    // RDMAV_HUGEPAGES_SAFE=1); probing the environment is not a reliable
    // discriminator, the EINVAL is. The widened MR stays inside the mapping
    // (an out-of-bounds request can widen past it; it was never bounds-checked
    // either), but its keys cover whole huge pages — for the padding this
    // exposes see the caller contract on TransferEngine::registerLocalMemory.
    //
    // Host memory only: a dma_buf export carries its own offset and size, and
    // device mappings report the base page size anyway. Zero-length requests
    // are left alone as well: widening them would turn a request that has
    // always been rejected into a successful whole-page registration.
    const bool hugetlb_backed =
        dmabuf_exp.method == DmabufExport::Method::kHostReg &&
        buffer_page_size > base_page_size;
    const bool needs_widening =
        hugetlb_backed && length > 0 &&
        ((reinterpret_cast<uintptr_t>(addr) % buffer_page_size) != 0 ||
         ((reinterpret_cast<uintptr_t>(addr) + length) % buffer_page_size) !=
             0);

    // A failed attempt is mapped back into the caller's error space; the
    // EINVAL sentinel only steers the retry below.
    auto toCallerError = [](int err) {
        return err == ERR_CONTEXT_EINVAL ? ERR_CONTEXT : err;
    };

    // The range one registration attempt covers. mr_base/mr_len are what is
    // handed to ibv_reg_mr (the caller's own range for the narrow attempt, the
    // enclosing huge pages for the widened one); chunks splits it at the device
    // max_mr_size.
    struct RegisteredPlan {
        void *mr_base = nullptr;
        size_t mr_len = 0;
        bool widened = false;
        std::vector<std::pair<void *, size_t>> chunks;
    };

    auto buildPlan = [&](void *base, size_t len, bool widened,
                         RegisteredPlan &plan) -> int {
        plan.mr_base = base;
        plan.mr_len = len;
        plan.widened = widened;
        plan.chunks.clear();
        if (chunk_limit > 0) {
            size_t offset = 0;
            do {
                auto *chunk_addr = static_cast<char *>(base) + offset;
                const size_t prefix = (uintptr_t)chunk_addr % alignment;
                if (prefix >= chunk_limit) {
                    LOG(ERROR)
                        << "Data Direct alignment prefix exceeds max_mr_size";
                    return ERR_INVALID_ARGUMENT;
                }
                size_t chunk_len = std::min(chunk_limit - prefix, len - offset);
                plan.chunks.emplace_back(chunk_addr, chunk_len);
                offset += chunk_len;
            } while (offset < len);
            if (plan.chunks.size() > 1) {
                LOG(WARNING) << "Auto-splitting buffer " << base << " (" << len
                             << " bytes) into " << plan.chunks.size()
                             << " chunks of <= " << chunk_limit
                             << " bytes each (device max_mr_size; "
                                "Mooncake#2017)";
            }
        } else {
            plan.chunks.emplace_back(base, len);
        }
        return 0;
    };

    // RdmaContext keys its MR map by base address and overwrites on a
    // duplicate, so a view aiming at an already-registered huge page would
    // silently drop the live MR. Every hugetlb registration therefore claims
    // the range it actually attempts — not just a widened one, and not the
    // widened range up front: claiming early would refuse the disjoint views
    // narrow-first exists to preserve. Claim, both attempts and release run
    // under one lock, because a batch registers buffers concurrently and two
    // views of one huge page would otherwise both pass the check.
    std::unique_lock<std::mutex> registry_lock(hugetlb_registry_mutex_,
                                               std::defer_lock);
    if (hugetlb_backed) registry_lock.lock();

    auto overlapsLocked = [&](const RegisteredPlan &plan) {
        for (auto &chunk : plan.chunks) {
            const uint64_t begin = (uint64_t)chunk.first;
            const size_t len = chunk.second;
            auto next = hugetlb_registered_regions_.upper_bound(begin);
            bool overlaps = next != hugetlb_registered_regions_.end() &&
                            next->first < begin + len;
            if (!overlaps && next != hugetlb_registered_regions_.begin()) {
                auto prev = std::prev(next);
                overlaps = prev->first + prev->second > begin;
            }
            if (overlaps) return true;
        }
        return false;
    };

    // Bases whose MR survived a failed rollback: the claim has to stay for
    // those, because a live MR still owns its base and handing it back would
    // let the next registration overwrite it in RdmaContext's map. It must NOT
    // stay for the other bases of the same registration — dropping all of them
    // because one chunk failed would strand the huge pages that did roll back.
    std::set<uint64_t> retained_bases;
    // Bases claimed by the attempt currently running or last succeeded.
    std::vector<uint64_t> claimed_bases;

    auto claimLocked = [&](const RegisteredPlan &plan) {
        for (auto &chunk : plan.chunks) {
            hugetlb_registered_regions_[(uint64_t)chunk.first] = chunk.second;
            claimed_bases.push_back((uint64_t)chunk.first);
        }
    };

    // Releases the claims of a failed or rolled-back attempt. A claim this
    // cannot release — its MR survived the rollback and is still live — would
    // otherwise be permanent: with no metadata entry, no chunk_map_ entry and
    // no alias, a later unregisterLocalMemory() cannot find that MR and every
    // registration of those huge pages is refused for the rest of the process.
    // recordOrphanBookkeepingLocked below publishes the bookkeeping a
    // successful registration would have published, so the cleanup stays
    // reachable from the caller's address.
    auto releaseClaimsLocked = [&](size_t chunk_count) {
        // A chunked registration that could not roll back completely stays
        // claimed as a whole. Its chunk_map_ entry is published below and names
        // every chunk, and the chunked unregister path deregisters whatever
        // that entry names without an ownership check, so the chunks that did
        // roll back have to keep their claim: releasing them would let a later
        // registration take those bases, which the cleanup would then tear down
        // as if they were its own. Retrying the registration is blocked by the
        // chunk that failed either way, since a retry covers the whole range.
        const bool retain_all = !retained_bases.empty() && chunk_count > 1;
        for (uint64_t base : claimed_bases)
            if (!retain_all && !retained_bases.contains(base))
                hugetlb_registered_regions_.erase(base);
        claimed_bases.clear();
    };

    // Makes a surviving MR of a failed attempt reachable for a later
    // unregisterLocalMemory(), which only knows the caller's address.
    auto recordOrphanBookkeepingLocked = [&](const RegisteredPlan &plan) {
        if (!hugetlb_backed || retained_bases.empty()) return;
        if (plan.chunks.size() > 1) {
            // A chunked buffer is re-enumerated through chunk_map_, which
            // unregister consults before any bookkeeping keyed by address.
            std::vector<uint64_t> chunk_addrs;
            chunk_addrs.reserve(plan.chunks.size());
            for (auto &chunk : plan.chunks)
                chunk_addrs.push_back((uint64_t)chunk.first);
            {
                std::lock_guard<std::mutex> lock(chunk_map_mutex_);
                chunk_map_[(uint64_t)addr] = std::move(chunk_addrs);
            }
            // Supersede any metadata-only record an earlier failed unregister
            // left at this address. The surviving MRs still need the chunked
            // MR cleanup; leaving a pending_republish_ entry in place would
            // make the next unregister take that branch, skip the MR lookup
            // and report success, stranding the MRs and their claims.
            markPendingDereg((uint64_t)addr);
            return;
        }
        // The single-buffer path deregisters by the caller's address, which
        // only resolves to the widened MR through the alias.
        if (plan.widened) {
            hugepage_widen_aliases_[(uint64_t)addr] = (uint64_t)plan.mr_base;
        }
        markPendingDereg((uint64_t)addr);
    };

    // Best-effort unregister of ONE chunk's MRs across all contexts. Used to
    // clean up a chunk whose registration failed part-way (some contexts
    // succeeded, one failed) BEFORE its metadata was committed — that chunk is
    // not a "committed" chunk, so rollbackPlan() below must not touch its
    // (never-added) metadata, but its partial MRs still need releasing.
    auto unregisterChunkMRs = [&](void *chunk_addr) {
        for (size_t i : registration_nics) {
            int ret = context_list_[i]->unregisterMemoryRegion(chunk_addr);
            if (ret) {
                LOG(WARNING) << "Rollback: failed to unregister chunk MR at "
                             << chunk_addr << " (ret=" << ret << ")";
                retained_bases.insert((uint64_t)chunk_addr);
            }
        }
    };

    // The metadata entry of a widened single-chunk registration sits at the
    // caller's address, not at the MR base (see buffer_desc.addr below); every
    // other registration keys its entries by chunk address. Rollback has to
    // remove by the key the entry was added under.
    auto metadataKeyForChunk = [&](const RegisteredPlan &plan,
                                   size_t ci) -> void * {
        return (plan.widened && plan.chunks.size() == 1)
                   ? addr
                   : plan.chunks[ci].first;
    };

    // Best-effort rollback of the first `committed` FULLY-committed chunks
    // (metadata added to the local segment desc AND MRs registered), i.e.
    // chunks [0, committed). `committed == 0` is a no-op. Metadata is removed
    // WITHOUT a per-chunk publish. Nothing added by a failed attempt was ever
    // published — the single publish happens after a successful attempt,
    // outside the registry lock — so there is nothing to republish here either.
    auto rollbackPlan = [&](const RegisteredPlan &plan, size_t committed) {
        size_t n = std::min(committed, plan.chunks.size());
        for (size_t ri = 0; ri < n; ++ri) {
            void *metadata_key = metadataKeyForChunk(plan, ri);
            int rc = metadata_->removeLocalMemoryBuffer(
                metadata_key, isOwnRdmaDesc, /*update_metadata=*/false);
            if (rc)
                LOG(WARNING) << "Rollback: failed to remove metadata for chunk "
                                "at "
                             << metadata_key << " (ret=" << rc << ")";
            unregisterChunkMRs(plan.chunks[ri].first);
        }
    };

    // Pre-touch decision is loop-invariant: it depends only on context_list_,
    // hardware_concurrency(), and the ORIGINAL buffer length (never chunk_len,
    // which is capped at max_mr_size and would silently disable pre-touch for a
    // >=4GiB buffer). Compute once above the attempts to avoid repeated
    // hardware_concurrency() OS queries per chunk.
    //
    // Pre-touch faults host pages in before the real registration. It gains
    // nothing for device memory registered through DMA-BUF, where each
    // pre-touch thread only adds a DMA-BUF import (and a BAR1 mapping) of its
    // block, so skip it there.
    const bool do_pre_touch =
        dmabuf_exp.method != DmabufExport::Method::kDmabufReg &&
        context_list_.size() > 0 && std::thread::hardware_concurrency() >= 4 &&
        length >= (size_t)4 * 1024 * 1024 * 1024;

    std::shared_ptr<RdmaRegistrationLease> active_lease;
    auto runChunks = [&](const RegisteredPlan &plan,
                         const std::shared_ptr<RdmaRegistrationLease> &lease,
                         int &err) {
        err = 0;
        auto &chunks = plan.chunks;
        for (size_t ci = 0; ci < chunks.size(); ++ci) {
            void *chunk_addr = chunks[ci].first;
            size_t chunk_len = chunks[ci].second;
            // Relative to the registration base, not the caller's address: a
            // widened registration starts before it.
            const uint64_t chunk_offset =
                reinterpret_cast<uintptr_t>(chunk_addr) -
                reinterpret_cast<uintptr_t>(plan.mr_base);
            DmabufExport chunk_dmabuf_exp = dmabuf_exp;
            if (chunk_dmabuf_exp.method == DmabufExport::Method::kDmabufReg)
                chunk_dmabuf_exp.offset += chunk_offset;

            if (do_pre_touch) {
                // Parallel pre-touch the memory to speed up registration.
                int ret = preTouchMemory(chunk_addr, chunk_len,
                                         registration_nics.front());
                if (ret != 0) {
                    // pre-touch is before MR registration for chunk ci, so ci
                    // has no MR/metadata yet: roll back only committed chunks
                    // [0, ci).
                    rollbackPlan(plan, ci);
                    err = ret;
                    return;
                }
            }

            /* Parallel register when:
            1. parallel_reg_mr is enabled via MC_ENABLE_PARALLEL_REG_MR;
            2. parallel_reg_mr not set, multiple contexts exist, memory
            pre-touched. force_sequential is used by batch operations to avoid
            nested parallelism.
            */
            int use_parallel_reg = 0;
            if (!force_sequential) {
                use_parallel_reg = globalConfig().parallel_reg_mr;
                if (use_parallel_reg == -1) {
                    use_parallel_reg =
                        registration_nics.size() > 1 && do_pre_touch;
                }
            }

            auto reg_start = std::chrono::steady_clock::now();

            if (use_parallel_reg) {
                std::vector<std::thread> reg_threads;
                reg_threads.reserve(registration_nics.size());
                std::vector<int> ret_codes(context_list_.size(), 0);
                const int ar = access_rights;  // Local copy for lambda capture

                for (size_t i : registration_nics) {
                    reg_threads.emplace_back([this, &ret_codes,
                                              chunk_dmabuf_exp, i, chunk_addr,
                                              chunk_len, ar]() {
                        ret_codes[i] = context_list_[i]->registerMemoryRegion(
                            chunk_addr, chunk_len, ar, chunk_dmabuf_exp);
                    });
                }

                for (auto &thread : reg_threads) thread.join();

                for (size_t i = 0; i < ret_codes.size(); ++i) {
                    if (ret_codes[i] != 0) {
                        LOG(ERROR) << "Failed to register memory region (chunk "
                                   << ci << ") with context " << i;
                        // chunk ci's MRs are partially registered but its
                        // metadata was never added; release ci's MRs, then roll
                        // back the committed chunks [0, ci).
                        unregisterChunkMRs(chunk_addr);
                        rollbackPlan(plan, ci);
                        err = ret_codes[i];
                        return;
                    }
                }
            } else {
                for (size_t i : registration_nics) {
                    int ret = context_list_[i]->registerMemoryRegion(
                        chunk_addr, chunk_len, access_rights, chunk_dmabuf_exp);
                    if (ret) {
                        LOG(ERROR) << "Failed to register memory region (chunk "
                                   << ci << ") with context " << i;
                        // chunk ci's MRs are partially registered but its
                        // metadata was never added; release ci's MRs, then roll
                        // back [0, ci).
                        unregisterChunkMRs(chunk_addr);
                        rollbackPlan(plan, ci);
                        err = ret;
                        return;
                    }
                }
            }

            auto reg_end = std::chrono::steady_clock::now();
            auto reg_duration_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(reg_end -
                                                                      reg_start)
                    .count();
            if (globalConfig().trace) {
                LOG(INFO) << "registerMemoryRegion: chunk " << ci << "/"
                          << chunks.size() << ", addr=" << chunk_addr
                          << ", length=" << chunk_len
                          << ", contexts=" << registration_nics.size() << "/"
                          << context_list_.size() << ", parallel="
                          << (use_parallel_reg ? "true" : "false")
                          << ", duration=" << reg_duration_ms << "ms";
            }

            // Registration faults in untouched host pages. Resolve the original
            // buffer's first page only after it has been pinned, or NUMA
            // discovery can retain "*" and select NICs on unrelated NUMA nodes.
            if (ci == 0 && name == kWildcardLocation) {
                const auto entries = getMemoryLocation(addr, length, true);
                resolved_name = entries[0].location;
            }

            // Collect per-context keys for THIS chunk (address-range lookup).
            // One slot per context; HCAs the chunk was not registered on keep
            // a zero key (and are not queried, which would log a missing MR).
            BufferDesc buffer_desc;
            buffer_desc.lkey.assign(context_list_.size(), 0);
            if (remote_accessible)
                buffer_desc.rkey.assign(context_list_.size(), 0);
            for (size_t i : registration_nics) {
                buffer_desc.lkey[i] = context_list_[i]->lkey(chunk_addr);
                if (remote_accessible)
                    buffer_desc.rkey[i] = context_list_[i]->rkey(chunk_addr);
            }
            // A narrowed HCA can still record a region without an MR (a NIC
            // that is not Data Direct-paired with the GPU), which could leave
            // the chunk reachable through no HCA at all.
            if (narrowed &&
                std::all_of(
                    buffer_desc.lkey.begin(), buffer_desc.lkey.end(),
                    [](BufferDesc::mr_key_t key) { return key == 0; })) {
                LOG(ERROR) << "MC_RDMA_NIC_SELECTION=local: no "
                              "topology-preferred HCA of "
                           << resolved_name << " holds an MR for " << chunk_addr
                           << "; fix the topology or set "
                              "MC_RDMA_NIC_SELECTION=all";
                unregisterChunkMRs(chunk_addr);
                rollbackPlan(plan, ci);
                err = ERR_DEVICE_NOT_FOUND;
                return;
            }
            buffer_desc.name = resolved_name;
            // A widened registration publishes the range the caller asked for,
            // not the padded one, so peers are told what was registered. The
            // keys still cover the whole MR, so this boundary is cooperative,
            // not enforced (see the caller contract on
            // TransferEngine::registerLocalMemory). Only the single-chunk case
            // can do this — a chunked buffer is re-enumerated through
            // chunk_map_ at unregister time, so each chunk's desc has to carry
            // the address it was added under.
            const bool publish_requested_range =
                plan.widened && chunks.size() == 1;
            buffer_desc.addr =
                (uint64_t)(publish_requested_range ? (uintptr_t)addr
                                                   : (uintptr_t)chunk_addr);
            buffer_desc.length = publish_requested_range ? length : chunk_len;
#ifdef ENABLE_MULTI_PROTOCOL
            buffer_desc.protocol = "rdma";
#endif
            buffer_desc.rdma_lease.ptr = lease;
            // Add to the LOCAL segment desc only (update_metadata=false); a
            // chunked buffer otherwise publishes to the metadata server once
            // PER CHUNK. The single publish happens below, after a successful
            // attempt.
            int rc = metadata_->addLocalMemoryBuffer(buffer_desc,
                                                     /*update_metadata=*/false);
            if (rc) {
                // ci's MRs are registered but its metadata add failed; release
                // ci's MRs, then roll back the committed chunks [0, ci).
                unregisterChunkMRs(chunk_addr);
                rollbackPlan(plan, ci);
                err = rc;
                return;
            }
        }
    };

    // Checks, claims and registers one plan; on failure it rolls back the MRs
    // and releases the claim, leaving `retained_bases` holding whatever could
    // not be released.
    auto runAttempt =
        [&](const RegisteredPlan &plan, int &err) {
            retained_bases.clear();
            claimed_bases.clear();
            if (hugetlb_backed) {
                if (overlapsLocked(plan)) {
                    LOG(ERROR)
                        << "HugeTLB registration at " << addr << " (" << length
                        << " bytes) overlaps a registration that is already "
                           "live. A hugepage-backed mapping can be registered "
                           "only once: register the mapping itself rather "
                           "than several views of it, or unregister the "
                           "earlier registration first.";
                    err = ERR_ADDRESS_OVERLAPPED;
                    return;
                }
                claimLocked(plan);
            }
            auto attempt_lease = RdmaRegistrationLease::create();
            runChunks(plan, attempt_lease, err);
            if (err == 0) {
                active_lease = std::move(attempt_lease);
                return;
            }
            if (hugetlb_backed) {
                releaseClaimsLocked(plan.chunks.size());
                recordOrphanBookkeepingLocked(plan);
            }
        };

    // The caller's own range first. Only a clean EINVAL on HugeTLB memory with
    // every partial MR rolled back can mean the range cannot be madvised as
    // given; anything else is reported as-is.
    RegisteredPlan used;
    int build_rc = buildPlan(addr, length, /*widened=*/false, used);
    if (build_rc) {
        return build_rc;
    }
    int first_err = 0;
    runAttempt(used, first_err);
    if (first_err != 0) {
        if (first_err != ERR_CONTEXT_EINVAL || !needs_widening ||
            !retained_bases.empty()) {
            if (registry_lock.owns_lock()) registry_lock.unlock();
            return toCallerError(first_err);
        }
        const uintptr_t begin = reinterpret_cast<uintptr_t>(addr);
        const uintptr_t wide_begin = begin - begin % buffer_page_size;
        const uintptr_t wide_end = (begin + length + buffer_page_size - 1) /
                                   buffer_page_size * buffer_page_size;
        RegisteredPlan wide;
        int wide_build_rc = buildPlan(reinterpret_cast<void *>(wide_begin),
                                      wide_end - wide_begin,
                                      /*widened=*/true, wide);
        if (wide_build_rc) {
            if (registry_lock.owns_lock()) registry_lock.unlock();
            return toCallerError(first_err);
        }
        // A widened registration is published under the caller's range and
        // deregistered through a single alias, which only holds while it stays
        // one MR. A chunked widened registration would have to publish its
        // padded chunks (making the padding addressable by peers) and would
        // not use the chunk_map_-based unregister path built for it. Before
        // this widening existed such a request simply failed with EINVAL, so
        // report the first error rather than weaken that guarantee.
        // Registering the hugepage-aligned mapping itself — which needs no
        // widening — always works.
        if (wide.chunks.size() > 1) {
            LOG(ERROR)
                << "HugeTLB registration at " << addr << " (" << length
                << " bytes) widens to " << (void *)wide_begin << " ("
                << wide.mr_len
                << " bytes), which exceeds the max_mr_size chunk limit. "
                   "Register the hugepage-aligned mapping itself instead "
                   "of a sub-view larger than max_mr_size.";
            if (registry_lock.owns_lock()) registry_lock.unlock();
            return toCallerError(first_err);
        }
        int wide_err = 0;
        runAttempt(wide, wide_err);
        if (wide_err != 0) {
            if (registry_lock.owns_lock()) registry_lock.unlock();
            // The widened range is an internal fallback; report the failure of
            // the range the caller actually asked for.
            return toCallerError(first_err);
        }
        used = std::move(wide);
    }

    // Publish the accumulated BufferDescs in a SINGLE metadata update (a
    // chunked buffer otherwise publishes once per chunk). Done outside the
    // registry lock so a slow metadata server cannot serialize unrelated
    // hugepage registrations.
    if (registry_lock.owns_lock()) registry_lock.unlock();
    if (update_metadata) {
        int rc = metadata_->updateLocalSegmentDesc();
        if (rc) {
            rollbackPlan(used, used.chunks.size());
            if (hugetlb_backed) {
                std::lock_guard<std::mutex> lock(hugetlb_registry_mutex_);
                releaseClaimsLocked(used.chunks.size());
                recordOrphanBookkeepingLocked(used);
            }
            return rc;
        }
    }

    // Remember chunk start-addresses so unregisterLocalMemory(addr) (which only
    // gets the base addr) can clean up every chunk.
    if (used.chunks.size() > 1) {
        std::vector<uint64_t> chunk_addrs;
        chunk_addrs.reserve(used.chunks.size());
        for (auto &chunk : used.chunks)
            chunk_addrs.push_back((uint64_t)chunk.first);
        std::lock_guard<std::mutex> lock(chunk_map_mutex_);
        chunk_map_[(uint64_t)addr] = std::move(chunk_addrs);
    }

    // The claims are kept for the live registration; only the alias still has
    // to be recorded, and only once the MR it points at really exists. A
    // registration that succeeded over the caller's own range has no alias.
    if (used.widened) {
        std::lock_guard<std::mutex> lock(hugetlb_registry_mutex_);
        hugepage_widen_aliases_[(uint64_t)addr] = (uint64_t)used.mr_base;
    }

    // A successful registration supersedes any half-finished unregister of an
    // earlier registration at this address.
    clearPending((uint64_t)addr);
    {
        std::lock_guard<std::mutex> lock(registration_leases_mutex_);
        registration_leases_[(uint64_t)addr].push_back(std::move(active_lease));
    }
    kfd_pin_anchor.held = false;
    return 0;
}

#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
void RdmaTransport::clearSkipRegistration(void *addr) {
    std::lock_guard<std::mutex> lock(skipped_hylink_fabric_mutex_);
    skipped_hylink_fabric_addrs_.erase(reinterpret_cast<uint64_t>(addr));
}
#endif

int RdmaTransport::unregisterLocalMemory(void *addr, bool update_metadata) {
    return unregisterLocalMemoryInternal(addr, update_metadata, false, false);
}

void RdmaTransport::releaseSliceRegistrationLease(Slice *slice) {
    if (!slice) return;
    auto *lease = slice->rdma.registration_lease;
    slice->rdma.registration_lease = nullptr;
    if (lease) lease->release();
}

bool RdmaTransport::acquireSliceRegistrationLease(
    Slice *slice, RdmaRegistrationLease *lease) {
    // Synthetic BufferDescs in unit tests bypass registerLocalMemory and carry
    // no lease.
    if (!slice || !lease) return true;
    if (!lease->tryAcquire()) return false;
    slice->rdma.registration_lease = lease;
    slice->cleanup_callback = &RdmaTransport::releaseSliceRegistrationLease;
    slice->cleanup_on_terminal = true;
    return true;
}

int RdmaTransport::unregisterLocalMemoryInternal(void *addr,
                                                 bool update_metadata,
                                                 bool force_sequential,
                                                 bool defer_publish_to_caller) {
    // Finish a cleanup whose MRs are already gone and whose final publish was
    // never delivered. This MUST stay first and MUST NOT touch verbs: a
    // disjoint view of the same range may have registered after our MRs were
    // released, and RdmaContext::unregisterMemoryRegion() resolves an address
    // by containing range, so an MR lookup here would deregister that view's
    // live MR.
    if (auto keys = lookupPendingRepublish((uint64_t)addr)) {
        int first_err = 0;
        std::vector<uint64_t> remaining;
        for (uint64_t key : *keys) {
            int rc = metadata_->removeLocalMemoryBuffer(
                reinterpret_cast<void *>(key), isOwnRdmaDesc,
                /*update_metadata=*/false);
            // An earlier attempt may have removed this entry already.
            if (rc && rc != ERR_ADDRESS_NOT_REGISTERED) {
                remaining.push_back(key);
                if (!first_err) first_err = rc;
            }
        }
        if (first_err) {
            markPendingRepublish((uint64_t)addr, std::move(remaining));
            return first_err;
        }
        if (update_metadata) {
            int rc = metadata_->updateLocalSegmentDesc();
            if (rc) {
                // The publish is still owed; keep whatever a retry must still
                // remove.
                markPendingRepublish((uint64_t)addr, std::move(remaining));
                return rc;
            }
            clearPending((uint64_t)addr);
            return 0;
        }
        if (defer_publish_to_caller) {
            // The batch publishes once for all members and clears this record
            // when that succeeds.
            markPendingRepublish((uint64_t)addr, std::move(remaining));
            return 0;
        }
        // The caller explicitly owes no publish, so nothing is left to finish.
        clearPending((uint64_t)addr);
        return 0;
    }

#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
    {
        std::lock_guard<std::mutex> lock(skipped_hylink_fabric_mutex_);
        auto it =
            skipped_hylink_fabric_addrs_.find(reinterpret_cast<uint64_t>(addr));
        if (it != skipped_hylink_fabric_addrs_.end()) {
            // Other transports may still fail. Keep the delegation mark so
            // retrying the engine-level unregister remains a no-op for RDMA.
            return 0;
        }
    }
#endif

    const uint64_t lease_base = reinterpret_cast<uint64_t>(addr);
    std::vector<std::shared_ptr<RdmaRegistrationLease>> leases;
    {
        std::lock_guard<std::mutex> lock(registration_leases_mutex_);
        auto it = registration_leases_.find(lease_base);
        if (it != registration_leases_.end()) {
            leases = it->second;
        }
    }
    std::vector<bool> was_draining(leases.size(), false);
    for (size_t i = 0; i < leases.size(); ++i) {
        bool preexisting = false;
        int busy = leases[i]->drain(unregister_drain_timeout_ms_, &preexisting);
        if (busy) {
            for (size_t j = 0; j < i; ++j) {
                leases[j]->abandonDrain(was_draining[j]);
            }
            LOG(ERROR) << "unregisterLocalMemory: buffer still in flight, "
                          "refusing deregister addr="
                       << addr;
            return busy;
        }
        was_draining[i] = preexisting;
    }
    struct LeaseDrainGuard {
        RdmaTransport *self;
        uint64_t base;
        std::vector<std::shared_ptr<RdmaRegistrationLease>> leases;
        std::vector<bool> was_draining;
        bool verbs_touched = false;
        bool completed = false;
        void markCompleted() {
            if (leases.empty() || completed) return;
            completed = true;
            std::lock_guard<std::mutex> lock(self->registration_leases_mutex_);
            auto it = self->registration_leases_.find(base);
            if (it == self->registration_leases_.end()) return;
            auto &vec = it->second;
            vec.erase(std::remove_if(
                          vec.begin(), vec.end(),
                          [&](const auto &entry) {
                              return std::find(leases.begin(), leases.end(),
                                               entry) != leases.end();
                          }),
                      vec.end());
            if (vec.empty()) self->registration_leases_.erase(it);
        }
        ~LeaseDrainGuard() {
            if (leases.empty() || completed) return;
            for (size_t i = 0; i < leases.size(); ++i) {
                if (verbs_touched) {
                    leases[i]->releaseDrainOwnership();
                } else {
                    leases[i]->abandonDrain(was_draining[i]);
                }
            }
        }
    } lease_guard{this, lease_base, std::move(leases), std::move(was_draining)};

    // Mooncake#2017: if this base buffer was split into chunks at registration,
    // unregister each chunk's MR + metadata entry (unregisterLocalMemory only
    // receives the base addr).
    std::vector<uint64_t> chunk_addrs;
    {
        std::lock_guard<std::mutex> lock(chunk_map_mutex_);
        auto it = chunk_map_.find((uint64_t)addr);
        if (it != chunk_map_.end()) {
            // Copy, but keep the entry until the whole unregister succeeds:
            // a retry re-enumerates the chunks through this map.
            chunk_addrs = it->second;
        }
    }
    // A HugeTLB sub-view registration is widened to whole huge pages after its
    // own range is rejected with EINVAL, so its MR lives at a base the caller
    // never sees. Deregister through that base; the metadata entry still sits
    // at the caller's address, which is what removeLocalMemoryBuffer() matches
    // on. A chunked buffer does not need it — a chunked registration is never
    // widened, so chunk_map_ already holds its MR bases — but the alias entry
    // still has to be released below.
    uint64_t widened_base = 0;
    bool widened = false;
    {
        std::lock_guard<std::mutex> lock(hugetlb_registry_mutex_);
        auto it = hugepage_widen_aliases_.find((uint64_t)addr);
        if (it != hugepage_widen_aliases_.end()) {
            widened = true;
            widened_base = it->second;
        }
    }
    if (!chunk_addrs.empty()) {
        // Unregister EVERY chunk even if one fails; remember the first error
        // and report it at the end. The chunk_map_ entry is erased only on
        // full success so a later retry re-runs the complete cleanup.
        int first_err = 0;

        // Metadata: remove each chunk from the local desc WITHOUT publishing (a
        // chunked buffer otherwise publishes to the metadata server once per
        // chunk); publish once after all removals, below.
        std::vector<uint64_t> remaining_keys;
        for (uint64_t ca : chunk_addrs) {
            int rc = metadata_->removeLocalMemoryBuffer(
                reinterpret_cast<void *>(ca), isOwnRdmaDesc,
                /*update_metadata=*/false);
            // ERR_ADDRESS_NOT_REGISTERED means an earlier attempt already
            // removed this chunk's metadata and then failed partway through
            // deregistration: tolerate it so the retry reaches the MR cleanup.
            if (rc && rc != ERR_ADDRESS_NOT_REGISTERED) {
                remaining_keys.push_back(ca);
                if (!first_err) first_err = rc;
            }
        }

        // MRs: unregister across contexts in PARALLEL (one thread per context,
        // each releasing all chunks) — the previous code did chunks × contexts
        // fully sequentially (e.g. 4 chunks × 8 NICs = 32 sequential
        // ibv_dereg_mr). Mirrors the parallel path used for single buffers.
        int use_parallel_unreg = 0;
        if (!force_sequential) {
            use_parallel_unreg = globalConfig().parallel_reg_mr;
            if (use_parallel_unreg == -1)
                use_parallel_unreg = context_list_.size() > 1;
        }
        int mr_err = 0;
        lease_guard.verbs_touched = true;
        if (use_parallel_unreg) {
            std::vector<std::thread> threads;
            threads.reserve(context_list_.size());
            std::vector<int> ret_codes(context_list_.size(), 0);
            for (size_t i = 0; i < context_list_.size(); ++i) {
                threads.emplace_back([this, &ret_codes, i, &chunk_addrs]() {
                    for (uint64_t ca : chunk_addrs) {
                        int ret = context_list_[i]->unregisterMemoryRegion(
                            reinterpret_cast<void *>(ca));
                        if (ret && !ret_codes[i]) ret_codes[i] = ret;
                    }
                });
            }
            for (auto &t : threads) t.join();
            for (int rc : ret_codes)
                if (rc && !mr_err) mr_err = rc;
        } else {
            for (uint64_t ca : chunk_addrs)
                for (auto &context : context_list_) {
                    int ret = context->unregisterMemoryRegion(
                        reinterpret_cast<void *>(ca));
                    if (ret) {
                        LOG(ERROR) << "Failed to unregister chunk MR at "
                                   << reinterpret_cast<void *>(ca);
                        if (!mr_err) mr_err = ret;
                    }
                }
        }
        if (!mr_err) {
            releaseKfdPinAnchor(addr);
            lease_guard.markCompleted();
        }
        if (!first_err) first_err = mr_err;

        // The chunk addresses are the MR bases (a chunked registration is
        // never widened), so they are what registerLocalMemoryInternal
        // recorded.
        // Erasing an absent key is a no-op, which keeps a non-hugetlb buffer's
        // unregister on the same path.
        //
        // Gated on the dereg outcome rather than on first_err: the republish
        // below can still fail, and returning with every MR gone but the claims
        // still held would refuse every later view of those huge pages.
        //
        // The chunk_map_ entry goes with the claims, not with first_err: an
        // entry that outlived its claims would name bases a later registration
        // is free to take, and a retry of this cleanup would then deregister
        // that registration's live MRs as if they were ours. On a partial dereg
        // failure both are kept, so a retry redoes the whole cleanup.
        if (!mr_err) {
            {
                std::lock_guard<std::mutex> registry_lock(
                    hugetlb_registry_mutex_);
                for (uint64_t ca : chunk_addrs)
                    hugetlb_registered_regions_.erase(ca);
                if (widened) hugepage_widen_aliases_.erase((uint64_t)addr);
            }
            std::lock_guard<std::mutex> lock(chunk_map_mutex_);
            chunk_map_.erase((uint64_t)addr);
        }

        // Publish the removals even when a deregistration failed: the local
        // desc no longer lists these chunks either way, and leaving the
        // advertisement stale would keep peers targeting MRs that are already
        // gone on some contexts. The chunk_map_ entry retained above keeps the
        // whole cleanup retryable; that retry re-runs the per-chunk cleanup
        // and publishes once it succeeds.
        int pub_rc = 0;
        if (update_metadata) pub_rc = metadata_->updateLocalSegmentDesc();
        if (mr_err) return first_err;

        // Every MR is gone and the chunk_map_ entry with it. From here on this
        // address must never reach an MR lookup again: a disjoint view may
        // register while the publish is still owed, and the retry in that case
        // goes through the metadata-only pending_republish_ branch above.
        if (!pub_rc && !first_err && !defer_publish_to_caller) {
            clearPending((uint64_t)addr);
            return 0;
        }
        markPendingRepublish((uint64_t)addr, std::move(remaining_keys));
        return first_err ? first_err : pub_rc;
    }

    int rc = metadata_->removeLocalMemoryBuffer(addr, isOwnRdmaDesc,
                                                update_metadata);
    // A missing metadata entry does NOT prove the MRs are gone: a partial
    // ibv_dereg_mr failure on an earlier attempt leaves live MRs behind it.
    // But a missing entry also occurs for an address that was never a
    // registration base (e.g. an interior pointer): fall through only for a
    // known pending cleanup, so the containing-range MR lookup cannot
    // deregister another registration's live MR.
    const bool metadata_missing = (rc == ERR_ADDRESS_NOT_REGISTERED);
    if (metadata_missing) {
        // A widened registration (aliased below) proves a live MR of ours still
        // sits at the caller's address even when no pending record was seeded,
        // so finish the cleanup rather than stranding the alias and the MR.
        if (!hasPendingDereg((uint64_t)addr) && !widened) {
            return ERR_ADDRESS_NOT_REGISTERED;
        }
    } else if (rc) {
        // Local metadata was removed but the publish failed; the MRs stay
        // live. Record the pending cleanup so a retry can still finish it.
        markPendingDereg((uint64_t)addr);
        return rc;
    }

    // force_sequential is used by batch operations to avoid nested parallelism
    int use_parallel_unreg = 0;
    if (!force_sequential) {
        use_parallel_unreg = globalConfig().parallel_reg_mr;
        if (use_parallel_unreg == -1) {
            use_parallel_unreg = context_list_.size() > 1;
        }
    }

    // The MR of a widened HugeTLB registration is keyed by its widened base.
    void *mr_addr = widened ? reinterpret_cast<void *>(widened_base) : addr;

    int dereg_err = 0;
    lease_guard.verbs_touched = true;
    if (use_parallel_unreg) {
        std::vector<std::thread> unreg_threads;
        unreg_threads.reserve(context_list_.size());
        std::vector<int> ret_codes(context_list_.size(), 0);

        for (size_t i = 0; i < context_list_.size(); ++i) {
            unreg_threads.emplace_back([this, &ret_codes, i, mr_addr]() {
                ret_codes[i] =
                    context_list_[i]->unregisterMemoryRegion(mr_addr);
            });
        }

        for (auto &thread : unreg_threads) {
            thread.join();
        }

        for (int ret : ret_codes) {
            if (ret && !dereg_err) dereg_err = ret;
        }
    } else {
        for (size_t i = 0; i < context_list_.size(); ++i) {
            int ret = context_list_[i]->unregisterMemoryRegion(mr_addr);
            if (ret && !dereg_err) dereg_err = ret;
        }
    }

    if (dereg_err) {
        LOG(ERROR) << "Failed to unregister memory region at " << addr;
        // The metadata entry is already gone; only the pending record keeps
        // the MR cleanup reachable from a later retry.
        if (!metadata_missing) markPendingDereg((uint64_t)addr);
        return dereg_err;
    }
    releaseKfdPinAnchor(addr);
    lease_guard.markCompleted();

    {
        // Every MR is gone at this point, so the registry entries describing
        // them have to go now — the republish below can still fail and return,
        // and a stranded entry would refuse every later view of that huge
        // page. Released before the dereg_err return above on purpose: there
        // the MR may still be live and a retry has to find the widened base it
        // must deregister.
        std::lock_guard<std::mutex> lock(hugetlb_registry_mutex_);
        hugetlb_registered_regions_.erase((uint64_t)mr_addr);
        if (widened) hugepage_widen_aliases_.erase((uint64_t)addr);
    }

    // The MRs are confirmed gone and the registry bookkeeping is released.
    // Whatever remains is metadata-only, finished from pending_republish_ so a
    // retry can never reach the MR lookup again.
    if (update_metadata) {
        if (metadata_missing) {
            // The earlier attempt removed the local metadata entry but failed
            // to publish that removal (which is what left this pending). The
            // MR cleanup above was then a no-op, so the retry reaches here
            // directly. On publish failure the record is kept.
            int pub_rc = metadata_->updateLocalSegmentDesc();
            if (pub_rc) {
                markPendingRepublish((uint64_t)addr, {(uint64_t)addr});
                return pub_rc;
            }
        }
        // The entry was removed in this call, and its removal was published by
        // removeLocalMemoryBuffer; or an earlier removal was published above.
        clearPending((uint64_t)addr);
        return 0;
    }
    if (defer_publish_to_caller) {
        // The batch publishes once for all members; it clears this record when
        // that succeeds.
        markPendingRepublish((uint64_t)addr, {(uint64_t)addr});
        return 0;
    }
    // The caller explicitly owes no publish, so nothing is left to finish.
    clearPending((uint64_t)addr);
    return 0;
}

bool RdmaTransport::acquireKfdPinAnchor(void *addr, const DmabufExport &exp) {
#ifdef USE_HIP_DMABUF
    auto &state = kfdPinAnchorState();
    if (!exp.alloc_base || state.load() == kKfdPinNoAnchor) return false;
    if (state.load() == kKfdPinUnprobed) {
        ibv_pd *pd = nullptr;
        for (auto &context : context_list_)
            if ((pd = context->pd())) break;
        if (!pd) return false;
        // HIP registrations wait here instead of pinning during the probe.
        static std::mutex probe_mutex;
        std::lock_guard<std::mutex> lock(probe_mutex);
        if (state.load() == kKfdPinUnprobed)
            state.store(probeKfdPin(pd, exp.device));
        if (state.load() != kKfdPinAnchor) return false;
    }

    std::lock_guard<std::mutex> lock(kfd_pin_anchor_mutex_);
    auto base = reinterpret_cast<uintptr_t>(exp.alloc_base);
    if (!kfd_pin_anchor_of_buffer_
             .emplace(reinterpret_cast<uintptr_t>(addr), base)
             .second)
        return false;
    auto &anchor = kfd_pin_anchors_[base];
    if (!anchor.mr) {
        // The peer-memory client pins the whole allocation for any range.
        for (auto &context : context_list_) {
            if (!context->pd()) continue;
            anchor.mr = ibv_reg_mr(context->pd(), exp.alloc_base, getpagesize(),
                                   IBV_ACCESS_LOCAL_WRITE);
            if (anchor.mr) break;
        }
        if (!anchor.mr) {
            const int err = errno;
            if (state.exchange(kKfdPinNoAnchor) == kKfdPinAnchor)
                LOG(WARNING)
                    << "amdgpu peer-memory pin unavailable (" << strerror(err)
                    << "); KFD will count registered GPU memory "
                       "twice in its free VRAM";
            kfd_pin_anchors_.erase(base);
            kfd_pin_anchor_of_buffer_.erase(reinterpret_cast<uintptr_t>(addr));
            return false;
        }
    }
    ++anchor.refs;
    return true;
#else
    return false;
#endif
}

void RdmaTransport::releaseKfdPinAnchor(void *addr) {
    std::lock_guard<std::mutex> lock(kfd_pin_anchor_mutex_);
    auto owner =
        kfd_pin_anchor_of_buffer_.find(reinterpret_cast<uintptr_t>(addr));
    if (owner == kfd_pin_anchor_of_buffer_.end()) return;
    auto anchor = kfd_pin_anchors_.find(owner->second);
    kfd_pin_anchor_of_buffer_.erase(owner);
    if (--anchor->second.refs) return;
    deregKfdPinAnchor(anchor->second.mr);
    kfd_pin_anchors_.erase(anchor);
}

int RdmaTransport::allocateLocalSegmentID() {
    auto desc = std::make_shared<SegmentDesc>();
    auto old_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (old_desc) *desc = *old_desc;
    desc->name = local_server_name_;
    // Store RDMA server name for dual-NIC setups; when it differs from
    // local_server_name_ the peer will use it for NIC path construction.
    if (rdma_server_name_ != local_server_name_) {
        desc->rdma_server_name = rdma_server_name_;
    }
#ifdef ENABLE_MULTI_PROTOCOL
    if (!desc->protocol.empty()) desc->protocol += ",";
    desc->protocol += "rdma";
#else
    desc->protocol = "rdma";
#endif
    for (auto &entry : context_list_) {
        TransferMetadata::DeviceDesc device_desc;
        device_desc.name = entry->deviceName();
        device_desc.lid = entry->lid();
        device_desc.gid = entry->gid();
        device_desc.dct_num = entry->dctNum();
        device_desc.dc_key = entry->dcKey();
        desc->devices.push_back(device_desc);
    }
    desc->topology = *(local_topology_.get());
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

int RdmaTransport::refreshLocalDeviceDesc(const std::string &device_name,
                                          uint32_t lid, const std::string &gid,
                                          uint32_t dct_num, uint64_t dc_key) {
    std::lock_guard<std::mutex> guard(local_desc_lock_);
    auto original_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!original_desc) {
        return ERR_ADDRESS_NOT_REGISTERED;
    }

    auto updated_desc = std::make_shared<SegmentDesc>(*original_desc);
    for (auto &device : updated_desc->devices) {
        if (device.name != device_name) continue;
        device.lid = lid;
        device.gid = gid;
        device.dct_num = dct_num;
        device.dc_key = dc_key;
        metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                                   std::move(updated_desc));
        int ret = metadata_->updateLocalSegmentDesc();
        if (ret) {
            auto rollback_desc = original_desc;
            metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                                       std::move(rollback_desc));
        }
        return ret;
    }

    return ERR_DEVICE_NOT_FOUND;
}

int RdmaTransport::registerLocalMemoryBatch(
    const std::vector<RdmaTransport::BufferEntry> &buffer_list,
    const std::string &location) {
#if defined(USE_CUDA) || defined(USE_SUPA)
    if (!globalConfig().with_nvidia_peermem) {
        for (auto &buffer : buffer_list) {
            int ret = registerLocalMemory(buffer.addr, buffer.length, location,
                                          true, false);
            if (ret) {
                LOG(WARNING)
                    << "RdmaTransport: Failed to register memory: addr "
                    << buffer.addr << " length " << buffer.length;
                return ret;
            }
        }
    } else {
#endif
        auto start = std::chrono::steady_clock::now();
        int first_error =
            runBoundedRegMrBatch(buffer_list.size(), [&](size_t i) {
                int ret = registerLocalMemoryInternal(
                    buffer_list[i].addr, buffer_list[i].length, location, true,
                    false, true);
                if (ret) {
                    LOG(WARNING)
                        << "RdmaTransport: Failed to register memory: addr "
                        << buffer_list[i].addr << " length "
                        << buffer_list[i].length;
                }
                return ret;
            });

        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - start)
                           .count();
        LOG(INFO) << "RdmaTransport: registered " << buffer_list.size()
                  << " buffers on "
                  << std::min(buffer_list.size(), maxConcurrentRegMr())
                  << " threads in " << elapsed << "ms";

        if (first_error) return first_error;
#if defined(USE_CUDA) || defined(USE_SUPA)
    }  // globalConfig().with_nvidia_peermem
#endif

    return metadata_->updateLocalSegmentDesc();
}

int RdmaTransport::unregisterLocalMemoryBatch(
    const std::vector<void *> &addr_list) {
    std::atomic<bool> any_cleaned{false};
    std::atomic<bool> any_not_registered{false};
    // Members whose cleanup completed in this call. Each left a
    // pending_republish_ record behind (empty when all it still owes is this
    // deferred publish), which is cleared once the collective publish lands.
    std::mutex cleaned_mutex;
    std::vector<void *> cleaned_addrs;
    int first_error = runBoundedRegMrBatch(addr_list.size(), [&](size_t i) {
#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
        {
            std::lock_guard<std::mutex> lock(skipped_hylink_fabric_mutex_);
            if (skipped_hylink_fabric_addrs_.count(
                    reinterpret_cast<uint64_t>(addr_list[i]))) {
                // No RDMA cleanup: exclude this address from cleaned_addrs so
                // a publish failure cannot seed pending_dereg_ for HyLink.
                any_cleaned.store(true, std::memory_order_relaxed);
                return 0;
            }
        }
#endif
        int ret =
            unregisterLocalMemoryInternal(addr_list[i], false, true,
                                          /*defer_publish_to_caller=*/true);
        // NOT_REGISTERED means nothing remains for this member: its metadata
        // entry is gone and no pending MR cleanup is recorded. A batch retry
        // after a partial failure always hits this for the members that
        // already succeeded — reporting it as an error would keep the
        // engine's region records stuck forever (un-re-registerable), while
        // the single-address path treats confirmed cleanup as success.
        if (ret == ERR_ADDRESS_NOT_REGISTERED) {
            any_not_registered.store(true, std::memory_order_relaxed);
            return 0;
        }
        if (ret) {
            LOG(WARNING) << "RdmaTransport: Failed to unregister memory: addr "
                         << addr_list[i];
        } else {
            any_cleaned.store(true, std::memory_order_relaxed);
            std::lock_guard<std::mutex> lock(cleaned_mutex);
            cleaned_addrs.push_back(addr_list[i]);
        }
        return ret;
    });

    // Publish even on failure: members that were cleaned have their metadata
    // entries removed locally, and this best-effort republish keeps the
    // remote advertisement from going stale.
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    if (!metadata_ret) {
        // The deferred publish landed. Drop the metadata-only records the
        // cleaned members left behind; on failure they stay put, so a retry
        // republishes through the pending_republish_ branch — which never
        // performs an MR lookup, so a view registered in the meantime is safe.
        std::lock_guard<std::mutex> lock(cleaned_mutex);
        for (void *addr : cleaned_addrs) {
            clearPending((uint64_t)addr);
        }
    }
    if (first_error) return first_error;
    if (metadata_ret) return metadata_ret;
    // Preserve the never-registered contract for the engine's multi-transport
    // aggregation: only report NOT_REGISTERED when every member was unknown
    // and nothing was actually cleaned.
    if (any_not_registered.load(std::memory_order_relaxed) &&
        !any_cleaned.load(std::memory_order_relaxed)) {
        return ERR_ADDRESS_NOT_REGISTERED;
    }
    return 0;
}

Status RdmaTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest> &entries) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR) << "RdmaTransport: Exceed the limitation of current batch's "
                      "capacity";
        return Status::InvalidArgument(
            "RdmaTransport: Exceed the limitation of capacity, batch id: " +
            std::to_string(batch_id));
    }

    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());
    std::vector<TransferTask *> task_list;
    for (auto &request : entries) {
        auto &task = batch_desc.task_list[task_id];
        ++task_id;
        task.batch_id = batch_id;
#ifdef USE_ASCEND_HETEROGENEOUS
        task.request = const_cast<TransferRequest *>(&request);
#else
        task.request = &request;
#endif
        task_list.push_back(&task);
    }
    return submitTransferTaskWithSeal(task_list);
}

Status RdmaTransport::submitTransferTaskWithSeal(
    const std::vector<TransferTask *> &task_list) {
    return submitTransferTask(task_list);
}

Status RdmaTransport::submitTransferTask(
    const std::vector<TransferTask *> &task_list) {
    return buildTransferTasks<false>(task_list, nullptr);
}

Status RdmaTransport::prepareTransferTasks(
    const std::vector<TransferTask *> &tasks, PreparedPost &post) {
    return buildTransferTasks<true>(tasks, &post);
}

template <bool prepare_only>
Status RdmaTransport::buildTransferTasks(
    const std::vector<TransferTask *> &task_list, PreparedPost *post) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    const auto congestion_control_mode =
        classic_congestion_control_mode_.load(std::memory_order_acquire);
    std::optional<TaskCongestionControllerMode> task_mode;
    switch (congestion_control_mode) {
        case ClassicCongestionControlMode::kOff:
            task_mode = TaskCongestionControllerMode::kOff;
            break;
        case ClassicCongestionControlMode::kObserve:
            task_mode = TaskCongestionControllerMode::kObserve;
            break;
        case ClassicCongestionControlMode::kEnforce:
            task_mode = TaskCongestionControllerMode::kEnforce;
            break;
        case ClassicCongestionControlMode::kUninitialized:
        case ClassicCongestionControlMode::kConflict:
            break;
    }
    if (task_mode) {
        for (auto *task : task_list) {
            task->rdma_congestion_control_mode = {true, *task_mode};
        }
    }
#endif
    std::vector<std::vector<Slice *>> slices_by_device(context_list_.size());
    struct PreparedRegion {
        Slice::mr_key_t lkey;
        std::shared_ptr<RdmaRegistrationLease> lease;
    };
    std::vector<std::vector<PreparedRegion>> regions_by_device;
    if constexpr (prepare_only) regions_by_device.resize(context_list_.size());
    std::unordered_map<SegmentID, std::shared_ptr<SegmentDesc>>
        target_segment_descs;
    auto local_segment_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    assert(local_segment_desc.get());
    // One per local device, only for a submission that takes several flushes.
    std::vector<LastPeerDevice> last_peer_devices;
    const auto &local_hca_list = local_segment_desc->topology.getHcaList();
    auto nic_hint_name = [&local_hca_list](int nic_hint) -> std::string_view {
        if (nic_hint < 0 ||
            static_cast<size_t>(nic_hint) >= local_hca_list.size()) {
            return {};
        }
        return local_hca_list[static_cast<size_t>(nic_hint)];
    };
    const size_t kBlockSize = globalConfig().slice_size;
    const int kMaxRetryCount = globalConfig().retry_cnt;
    const size_t kFragmentSize = globalConfig().fragment_limit;
    const size_t kSubmitWatermark =
        globalConfig().max_wr * globalConfig().num_qp_per_ep;
    size_t pending_slice_count = 0;
    auto flush_pending_slices = [&]() {
        for (size_t dev = 0; dev < slices_by_device.size(); ++dev) {
            auto &bucket = slices_by_device[dev];
            if (bucket.empty()) continue;
            context_list_[dev]->submitPostSend(
                bucket,
                last_peer_devices.empty() ? nullptr : &last_peer_devices[dev]);
            bucket.clear();
        }
        pending_slice_count = 0;
    };
    auto fail_unposted_slices = [&]() {
        for (auto &bucket : slices_by_device) {
            for (auto *slice : bucket) slice->markFailed();
            bucket.clear();
        }
        pending_slice_count = 0;
    };

    // Fabricate a zero-length failed slice for unstarted tasks so that the
    // existing success + failed == slice_count terminal check can drive the
    // task to FAILED without special-casing, and ~TransferTask reclaims the
    // slice.
    auto &slice_pool = RdmaSlicePool::get();
    auto &fallback_slice_cache = getSliceCache();
    auto fail_unstarted_tasks = [&](size_t first_task_index) {
        for (size_t i = first_task_index; i < task_list.size(); ++i) {
            auto &task = *task_list[i];
            Slice *slice = slice_pool.allocate(&fallback_slice_cache);
            assert(slice);
            slice->source_addr = nullptr;
            slice->length = 0;
            slice->task = &task;
            slice->status = Slice::PENDING;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            slice->rdma_congestion_control_slice_ordinal =
                task.slice_list.size();
#endif
            slice_pool.acquireSliceList(task.slice_list);
            task.slice_list.push_back(slice);
            __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
            __atomic_store_n(&task.completion_state, Slice::kCompletionSealBit,
                             __ATOMIC_RELEASE);
            slice->markFailed();
        }
    };
    bool current_task_unsealed = false;
    auto fail_task_and_cleanup = [&](TransferTask &task, Slice *slice,
                                     size_t task_index) {
        if constexpr (prepare_only) return;  // No work has been published.
        task.total_bytes += slice->length;
        __sync_fetch_and_add(&task.slice_count, 1);
        if (!current_task_unsealed) {
            __atomic_store_n(&task.completion_state, Slice::kCompletionSealBit,
                             __ATOMIC_RELEASE);
        }
        slice->markFailed();
        if (current_task_unsealed) {
            Slice::sealTaskSubmission(&task);
            current_task_unsealed = false;
        }
        fail_unposted_slices();
        fail_unstarted_tasks(task_index + 1);
    };
    size_t task_index = 0, request_index = 0;
    BatchRdmaDeviceCache local_device_cache;
    int last_local_buffer_id = -1;
    int last_local_device_id = -1;
    int last_local_device_buffer_id = -1;
    int last_remote_buffer_id = -1;
    int last_remote_device_id = -1;
    int last_remote_device_buffer_id = -1;
    bool has_last_remote_target = false;
    SegmentID last_remote_target_id = 0;
    SegmentDesc *last_target_desc = nullptr;
    const bool prefer_dest_nic = globalConfig().rdma_write_prefer_dest_nic;
    while (task_index < task_list.size()) {
        assert(task_list[task_index]);
        auto &task = *task_list[task_index];
        const size_t current_task_index = task_index;
        assert(task.request);
        const bool is_first_request = (request_index == 0);
        auto &request = task.request[request_index++];
        const bool is_last_request = (request_index == task.request_count);
        if (is_last_request) {
            ++task_index;
            request_index = 0;
        }
        if (!has_last_remote_target ||
            request.target_id != last_remote_target_id) {
            auto target_desc_it = target_segment_descs.find(request.target_id);
            if (target_desc_it == target_segment_descs.end()) {
                target_desc_it =
                    target_segment_descs
                        .emplace(
                            request.target_id,
                            metadata_->getSegmentDescByID(request.target_id))
                        .first;
            }
            last_target_desc = target_desc_it->second.get();
            last_remote_buffer_id = -1;
            last_remote_device_id = -1;
            last_remote_device_buffer_id = -1;
            last_remote_target_id = request.target_id;
            has_last_remote_target = true;
        }
        SegmentDesc *target_segment_desc_ptr = last_target_desc;
        // MC_RDMA_WRITE_PREFER_DEST_NIC: a WRITE into the peer's GPU memory
        // starts from the HCA the peer's topology picks for that GPU.
        const bool write_dest_nic =
            prefer_dest_nic && request.opcode == TransferRequest::WRITE;
        auto destination_nic = [&](uint64_t offset, size_t length,
                                   std::string_view &nic) {
            int buffer_id = -1, device_id = -1;
            const int hint_device_id =
                last_remote_device_buffer_id == last_remote_buffer_id
                    ? last_remote_device_id
                    : -1;
            const int rc = selectDestinationNic(
                target_segment_desc_ptr, offset, length, nic, buffer_id,
                device_id, last_remote_buffer_id, hint_device_id);
            if (rc == 0) {
                last_remote_buffer_id = buffer_id;
                last_remote_device_id = device_id;
                last_remote_device_buffer_id = buffer_id;
            }
            return rc;
        };

        // Select once per request so all of its slices normally use the same
        // local RNIC. The advisory hint affects initial submission only;
        // submit-level retries keep the existing topology policy.
        auto request_buffer_id = -1, request_device_id = -1;
        std::string_view request_hint;
        bool select_per_slice = false;
        if (request.advise_retry_cnt == 0) {
            request_hint = nic_hint_name(request.nic_hint);
            // A destination range that no single remote MR covers may span
            // two GPUs; its slices end at remote MR boundaries, so each one
            // selects with its own destination.
            if (request_hint.empty() && write_dest_nic)
                select_per_slice =
                    destination_nic(request.target_offset, request.length,
                                    request_hint) != 0;
        }
        const int local_hint_device_id =
            request_hint.empty() &&
                    last_local_device_buffer_id == last_local_buffer_id
                ? last_local_device_id
                : -1;
        if (select_per_slice ||
            local_device_cache.select(
                local_segment_desc, (uint64_t)request.source, request.length,
                request_buffer_id, request_device_id, [&] {
                    return selectDevice(
                        local_segment_desc.get(), (uint64_t)request.source,
                        request.length, request_hint, request_buffer_id,
                        request_device_id, 0, last_local_buffer_id,
                        local_hint_device_id);
                })) {
            request_buffer_id = -1;
            request_device_id = -1;
        } else {
            last_local_buffer_id = request_buffer_id;
            // A hinted pick follows the hint, not the source buffer, so
            // unhinted requests must not reuse it.
            if (request_hint.empty()) {
                last_local_device_id = request_device_id;
                last_local_device_buffer_id = request_buffer_id;
            }
        }

        SliceLengthCalculator slice_calc{request,
                                         kBlockSize,
                                         kFragmentSize,
                                         local_segment_desc.get(),
                                         target_segment_desc_ptr,
                                         &last_local_buffer_id,
                                         &last_remote_buffer_id,
                                         request_buffer_id >= 0};
        if (is_first_request) current_task_unsealed = false;
        if (request.length == 0 && is_last_request) {
            Slice::sealTaskSubmission(&task);
            current_task_unsealed = false;
        }
        for (uint64_t offset = 0; offset < request.length;) {
            size_t slice_length = slice_calc.calculate(offset);
            const bool single_slice_task = is_first_request &&
                                           is_last_request && offset == 0 &&
                                           slice_length == request.length;
            if (!single_slice_task && !current_task_unsealed) {
                Slice::unsealTaskSubmission(&task);
                current_task_unsealed = true;
            }

            Slice *slice = slice_pool.allocate(&fallback_slice_cache);
            assert(slice);
            slice->source_addr = (char *)request.source + offset;
            slice->length = slice_length;
            slice->source_location.clear();
            slice->opcode = request.opcode;
            slice->rdma.dest_addr = request.target_offset + offset;
            slice->rdma.retry_cnt = request.advise_retry_cnt;
            slice->rdma.max_retry_cnt = kMaxRetryCount;
            slice->rdma.endpoint = nullptr;
            slice->rdma.dc_target = nullptr;
            slice->rdma.auto_gid_token = {};
            slice->rdma.registration_lease = nullptr;
            slice->task = &task;
            slice->target_id = request.target_id;
            slice->status = Slice::PENDING;
            slice->ts = 0;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            slice->rdma_congestion_control_slice_ordinal =
                task.slice_list.size();
#endif
            slice_pool.acquireSliceList(task.slice_list);
            task.slice_list.push_back(slice);

            int buffer_id = -1, device_id = -1,
                retry_cnt = request.advise_retry_cnt;
            bool found_device = false;
            // Selected but inactive RNICs, named in the error below.
            std::set<int> inactive_device_ids;
            if (request_buffer_id >= 0 && request_device_id >= 0) {
                auto &request_context = context_list_[request_device_id];
                if (request_context && request_context->active()) {
                    found_device = true;
                    buffer_id = request_buffer_id;
                    device_id = request_device_id;
                } else if (request_context) {
                    inactive_device_ids.insert(request_device_id);
                }
            }
            while (retry_cnt < kMaxRetryCount && !found_device) {
                // The request-level lookup above can fail when a request spans
                // registered-memory boundaries even though each slice is
                // valid. Honor the hint for the initial per-slice attempt too,
                // then drop it so retries can fail over to another RNIC.
                std::string_view slice_hint;
                if (retry_cnt == 0) {
                    slice_hint = nic_hint_name(request.nic_hint);
                    if (slice_hint.empty() && write_dest_nic)
                        destination_nic(slice->rdma.dest_addr, slice->length,
                                        slice_hint);
                }
                const int slice_hint_device_id =
                    slice_hint.empty() &&
                            last_local_device_buffer_id == last_local_buffer_id
                        ? last_local_device_id
                        : -1;
                if (selectDevice(local_segment_desc.get(),
                                 (uint64_t)slice->source_addr, slice->length,
                                 slice_hint, buffer_id, device_id, retry_cnt++,
                                 last_local_buffer_id, slice_hint_device_id))
                    continue;
                assert(device_id >= 0 &&
                       static_cast<size_t>(device_id) < context_list_.size());
                auto &context = context_list_[device_id];
                assert(context.get());
                if (!context->active()) {
                    inactive_device_ids.insert(device_id);
                    continue;
                }
                assert(buffer_id >= 0 &&
                       static_cast<size_t>(buffer_id) <
                           local_segment_desc->buffers.size());
                assert(local_segment_desc->buffers[buffer_id].lkey.size() ==
                       context_list_.size());
                found_device = true;
                last_local_buffer_id = buffer_id;
                if (slice_hint.empty()) {
                    last_local_device_id = device_id;
                    last_local_device_buffer_id = buffer_id;
                }
                break;
            }
            if (!found_device) {
                auto source_addr = slice->source_addr;
                std::string reason;
                if (inactive_device_ids.empty()) {
                    reason = "no selectable registered buffer covers " +
                             std::to_string(slice->length) +
                             " bytes at this address; registered buffers: " +
                             std::to_string(local_segment_desc->buffers.size());
                } else {
                    reason = "selected RNIC(s) inactive:";
                    const char *separator = " ";
                    for (const int device_id : inactive_device_ids) {
                        reason += separator;
                        reason += context_list_[device_id]->deviceName();
                        separator = ", ";
                    }
                }
                fail_task_and_cleanup(task, slice, current_task_index);
                LOG(ERROR)
                    << "Memory region not registered by any active device(s): "
                    << source_addr << " (" << reason << ")";
                return Status::AddressNotRegistered(
                    "Memory region not registered by any active device(s): " +
                    std::to_string(reinterpret_cast<uintptr_t>(source_addr)) +
                    " (" + reason + ")");
            } else {
                auto &context = context_list_[device_id];
                if (!context->active()) {
                    fail_task_and_cleanup(task, slice, current_task_index);
                    LOG(ERROR) << "Device " << device_id << " is not active";
                    return Status::InvalidArgument("Device " +
                                                   std::to_string(device_id) +
                                                   " is not active");
                }
                const auto &local_buffer =
                    local_segment_desc->buffers[buffer_id];
                slice->rdma.source_lkey = local_buffer.lkey[device_id];
                if constexpr (prepare_only) {
                    // Keep the registration identity, not an in-flight claim.
                    // An idle handle must not block unregisterLocalMemory().
                    regions_by_device[device_id].push_back(
                        {slice->rdma.source_lkey, local_buffer.rdma_lease.ptr});
                } else if (!acquireSliceRegistrationLease(
                               slice, local_buffer.rdma_lease.ptr.get())) {
                    fail_task_and_cleanup(task, slice, current_task_index);
                    LOG(ERROR) << "unregisterLocalMemory in progress; refusing "
                                  "submit for buffer still draining addr="
                               << slice->source_addr;
                    return Status::BatchBusy(
                        "RdmaTransport: local MR is draining for unregister");
                }
                if (globalConfig().log_rdma_slice_affinity) {
                    slice->source_location = resolveBufferLocation(
                        local_buffer,
                        reinterpret_cast<uint64_t>(slice->source_addr));
                }
                auto &dev_bucket =
                    slices_by_device[static_cast<size_t>(device_id)];
                if (dev_bucket.empty()) {
                    dev_bucket.reserve(
                        std::min<size_t>(kSubmitWatermark, task_list.size()));
                }
                if (single_slice_task) {
                    task.total_bytes = slice->length;
                    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
                    // Seal while task is exclusive to this thread (no RFO).
                    __atomic_store_n(&task.completion_state,
                                     Slice::kCompletionSealBit,
                                     __ATOMIC_RELEASE);
                } else {
                    task.total_bytes += slice->length;
                    __sync_fetch_and_add(&task.slice_count, 1);
                }
                dev_bucket.push_back(slice);
            }

            offset += slice->length;
            if (is_last_request && offset >= request.length &&
                current_task_unsealed) {
                Slice::sealTaskSubmission(&task);
                current_task_unsealed = false;
            }

            // Flush prepared slices so TE worker post can overlap with slice
            // preparation
            if constexpr (!prepare_only) {
                if (++pending_slice_count >= kSubmitWatermark) {
                    // Picking a peer HCA again at every flush would advance the
                    // peer's round-robin counter several times per submission.
                    if (local_segment_desc->topology.isRoundRobin())
                        last_peer_devices.resize(context_list_.size());
                    flush_pending_slices();
                }
            }
        }
    }

    if constexpr (prepare_only) {
        struct Route {
            std::shared_ptr<RdmaContext> context;
            std::vector<Slice *> slices;
            std::vector<PreparedRegion> regions;
        };
        std::vector<Route> routes;
        for (size_t dev = 0; dev < slices_by_device.size(); ++dev) {
            auto &slices = slices_by_device[dev];
            if (slices.empty()) continue;
            routes.push_back({context_list_[dev], std::move(slices),
                              std::move(regions_by_device[dev])});
        }
        *post = [routes = std::move(routes)] {
            // Validate every local key before publishing any slice. A drained
            // registration stays closed even if the address is reused.
            bool registered = true;
            for (const auto &route : routes) {
                for (size_t i = 0; i < route.slices.size(); ++i) {
                    auto *slice = route.slices[i];
                    // Failover may have moved this slice to a different local
                    // RNIC. Start each post with its prepared local MR and let
                    // the worker resolve the current peer key and live rail.
                    ThreadLocalSliceCache::releaseResources(slice);
                    const auto dest_addr = slice->rdma.dest_addr;
                    slice->rdma = {};
                    slice->rdma.dest_addr = dest_addr;
                    const auto &region = route.regions[i];
                    slice->rdma.source_lkey = region.lkey;
                    if (!acquireSliceRegistrationLease(slice,
                                                       region.lease.get()))
                        registered = false;
                    slice->rdma.retry_cnt =
                        slice->task->request->advise_retry_cnt;
                    slice->rdma.max_retry_cnt = globalConfig().retry_cnt;
                    slice->status = Slice::PENDING;
                    slice->ts = 0;
                }
            }
            if (!registered) {
                // Terminal callbacks also release claims acquired earlier.
                for (const auto &route : routes)
                    for (auto *slice : route.slices) slice->markFailed();
                return Status::BatchBusy(
                    "Prepared local RDMA registration is draining");
            }

            Status result = Status::OK();
            for (const auto &route : routes) {
                if (!route.context->active() ||
                    route.context->submitPostSend(route.slices) != 0) {
                    for (auto *slice : route.slices) slice->markFailed();
                    result = Status::Context("Prepared RDMA route unavailable");
                }
            }
            return result;
        };
    } else {
        flush_pending_slices();
    }
    return Status::OK();
}

void RdmaTransport::synchronizePosts() const {
    // The worker holds its lifecycle lock from the final cancellation check
    // through ibv_post_send. An earlier post has left by the time we acquire
    // the lock. A later one observes cancellation via the same lock. Cover
    // every source RNIC because a retry can move between workers.
    for (const auto &context : context_list_) {
        if (!context) continue;
        for (const auto &gate : context->endpoint_lifecycle_locks_) {
            std::lock_guard<std::mutex> lock(*gate);
        }
    }
}

Status RdmaTransport::getTransferStatus(BatchID batch_id,
                                        std::vector<TransferStatus> &status) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    status.resize(task_count);
    for (size_t task_id = 0; task_id < task_count; task_id++) {
        auto &task = batch_desc.task_list[task_id];
        uint64_t success_slice_count =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
        uint64_t failed_slice_count =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
        // Completion counters publish the preceding byte updates. Read bytes
        // afterwards so a terminal status cannot carry a stale byte count.
        status[task_id].transferred_bytes =
            __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
        if (success_slice_count + failed_slice_count == task.slice_count) {
            if (failed_slice_count)
                status[task_id].s = TransferStatusEnum::FAILED;
            else
                status[task_id].s = TransferStatusEnum::COMPLETED;
            __atomic_store_n(&task.is_finished, true, __ATOMIC_RELAXED);
        } else {
            status[task_id].s = TransferStatusEnum::WAITING;
        }
    }
    return Status::OK();
}

Status RdmaTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                        TransferStatus &status) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "RdmaTransport::getTransportStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }
    auto &task = batch_desc.task_list[task_id];
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Pair with Slice::markSuccess(): observe completion before reading bytes.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    if (success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count)
            status.s = TransferStatusEnum::FAILED;
        else
            status.s = TransferStatusEnum::COMPLETED;
        __atomic_store_n(&task.is_finished, true, __ATOMIC_RELAXED);
    } else {
        status.s = TransferStatusEnum::WAITING;
    }
    return Status::OK();
}

RdmaTransport::SegmentID RdmaTransport::getSegmentID(
    const std::string &segment_name) {
    return metadata_->getSegmentID(segment_name);
}

bool RdmaTransport::notifyEnabled() const {
    return notify_enabled_.value_or(globalConfig().rdma_notify_enabled);
}

int RdmaTransport::sendNativeNotify(
    const std::string &peer_server_name,
    const TransferMetadata::NotifyDesc &notify) {
    if (!RdmaEndPoint::notificationFits(notify)) return ERR_NOT_IMPLEMENTED;
    if (context_list_.empty() || !context_list_.front()->nativeNotifyEnabled())
        return ERR_NOT_IMPLEMENTED;
    auto peer = metadata_->getSegmentDescByName(peer_server_name);
    if (!peer) return ERR_METADATA;
    if (peer->devices.empty()) return ERR_NOT_IMPLEMENTED;
    auto context = context_list_.front();
    const auto *device = &peer->devices.front();
    for (const auto &candidate : peer->devices)
        if (candidate.name == context->deviceName()) {
            device = &candidate;
            break;
        }
    auto path = MakeNicPath(peer->nicPathServerName(), device->name);
    auto lifecycle_lock = context->lockEndpointLifecycle(path);
    if (!context->active() || context->isConnectPaused(path))
        return ERR_ENDPOINT;
    auto endpoint = context->endpoint(path);
    if (!endpoint) return ERR_ENDPOINT;
    // Neither handshake RPCs nor send-slot waits may hold the lifecycle gate:
    // passive setup and retirement need it to make progress.
    lifecycle_lock.unlock();
    int ret =
        endpoint->readyToSend() ? 0 : endpoint->setupConnectionsByActive();
    lifecycle_lock.lock();
    if (context->findEndpoint(path) != endpoint || !context->active())
        return ERR_ENDPOINT;
    lifecycle_lock.unlock();
    if (!ret) ret = endpoint->sendNotification(notify);
    // Never replay a send whose delivery is uncertain. A later call may
    // create a fresh endpoint after a link fault, using the normal lifecycle.
    lifecycle_lock.lock();
    if (endpoint->retired() || endpoint->notificationNeedsReconnect())
        context->deleteEndpointByPtr(endpoint.get());
    return ret;
}

int RdmaTransport::onSetupRdmaConnections(const HandShakeDesc &peer_desc,
                                          HandShakeDesc &local_desc) {
    auto local_nic_name = getNicNameFromNicPath(peer_desc.peer_nic_path);
    if (local_nic_name.empty()) {
        local_desc.reply_msg =
            "Invalid peer_nic_path in handshake: " + peer_desc.peer_nic_path;
        return ERR_INVALID_ARGUMENT;
    }

    std::shared_ptr<RdmaContext> context;
    int index = 0;
    for (auto &entry : local_topology_->getHcaList()) {
        if (entry == local_nic_name) {
            context = context_list_[index];
            break;
        }
        index++;
    }
    if (!context) {
        local_desc.reply_msg =
            "Local RDMA context not found for handshake NIC: " + local_nic_name;
        return ERR_INVALID_ARGUMENT;
    }

    if (context->dcEnabled() && !peer_desc.ctrl_channel) {
        local_desc.reply_msg =
            "Local RDMA context " + local_nic_name +
            " is running in RDMA DC mode and rejects RC connection handshake";
        LOG(WARNING) << "[Handshake] " << local_desc.reply_msg << " from "
                     << peer_desc.local_nic_path;
        return ERR_NOT_IMPLEMENTED;
    }

    // Use existing endpoint or create new one.
    auto endpoint_lifecycle_lock =
        context->lockEndpointLifecycle(peer_desc.local_nic_path);
    auto endpoint = context->endpoint(peer_desc.local_nic_path);
    if (!endpoint) {
        local_desc.reply_msg = "Local RDMA endpoint unavailable for " +
                               local_nic_name + " <- " +
                               peer_desc.local_nic_path;
        return ERR_ENDPOINT;
    }
    int ret = endpoint->setupConnectionsByPassive(peer_desc, local_desc);
    if (endpoint->retired()) {
        context->deleteEndpointByPtr(endpoint.get());
        if (ret == ERR_ENDPOINT) {
            // setupConnectionsByPassive() can retire a stale endpoint before
            // creating a usable passive connection for this incoming handshake.
            // That is a local endpoint-store race, not necessarily a peer
            // handshake failure, so absorb it once with a fresh endpoint.
            local_desc = HandShakeDesc();
            endpoint = context->endpoint(peer_desc.local_nic_path);
            if (!endpoint) {
                local_desc.reply_msg =
                    "Fresh local RDMA endpoint unavailable after retiring "
                    "stale endpoint for " +
                    local_nic_name + " <- " + peer_desc.local_nic_path;
                return ERR_ENDPOINT;
            }
            ret = endpoint->setupConnectionsByPassive(peer_desc, local_desc);
            if (endpoint->retired())
                context->deleteEndpointByPtr(endpoint.get());
        }
    }
    return ret;
}

int RdmaTransport::initializeRdmaResources() {
    auto hca_list = local_topology_->getHcaList();
    for (auto &device_name : hca_list) {
        auto context = std::make_shared<RdmaContext>(*this, device_name);
        auto &config = globalConfig();
        size_t cq_per_ctx = config.num_cq_per_ctx;
        if (cq_per_ctx < static_cast<size_t>(config.workers_per_ctx)) {
            cq_per_ctx = static_cast<size_t>(config.workers_per_ctx);
            LOG(INFO) << "Increasing RDMA CQ count for " << device_name
                      << " to match workers_per_ctx=" << config.workers_per_ctx
                      << " for worker-owned endpoint polling";
        }
        int ret = context->construct(
            cq_per_ctx, config.num_comp_channels_per_ctx, config.port,
            config.gid_index, config.max_cqe, config.max_ep_per_ctx);
        if (ret) {
            local_topology_->disableDevice(device_name);
            LOG(WARNING) << "Disable device " << device_name;
            // Keep context_list_ index-aligned with getHcaList(): both it and
            // BufferDesc::lkey are subscripted by the HCA index, which
            // disableDevice() leaves in place. Dropping a slot would make a
            // later device_id name the wrong RNIC or run off the end. A
            // never-constructed context is an inert placeholder; the partially
            // built one is released so it does not pin an open uverbs fd.
            auto placeholder =
                std::make_shared<RdmaContext>(*this, device_name);
            placeholder->set_active(false);
            context_list_.push_back(std::move(placeholder));
        } else {
            context_list_.push_back(context);
        }
    }
    if (local_topology_->empty()) {
        LOG(ERROR) << "RdmaTransport: No available RNIC";
        return ERR_DEVICE_NOT_FOUND;
    }
    if (globalConfig().rdma_nic_selection == NicSelection::LOCAL) {
        // Index by context_list_ slot. A failed RNIC keeps its placeholder
        // slot but disableDevice() already removed it from every preferred
        // list, so it never enters the map.
        std::vector<std::string> context_names;
        context_names.reserve(context_list_.size());
        for (const auto &context : context_list_)
            context_names.push_back(context->deviceName());
        local_nic_map_ = buildPreferredNicIndexMap(local_topology_->getMatrix(),
                                                   context_names);
        for (const auto &entry : local_nic_map_) {
            if (entry.first.rfind(GPU_PREFIX, 0) != 0) continue;
            std::string nic_list;
            for (size_t i : entry.second) {
                if (!nic_list.empty()) nic_list += ",";
                nic_list += context_names[i];
            }
            LOG(INFO) << "RdmaTransport: MC_RDMA_NIC_SELECTION=local, "
                      << entry.first << " registers on [" << nic_list << "]";
        }
    }
    return 0;
}

int RdmaTransport::startHandshakeDaemon(std::string &local_server_name) {
    return metadata_->startHandshakeDaemon(
        std::bind(&RdmaTransport::onSetupRdmaConnections, this,
                  std::placeholders::_1, std::placeholders::_2),
        metadata_->localRpcMeta().rpc_port, metadata_->localRpcMeta().sockfd);
}

// According to the request desc, offset and length information, find proper
// buffer_id and device_id as output.
// Return 0 if successful, ERR_ADDRESS_NOT_REGISTERED otherwise.
namespace {

bool isSelectableRdmaBuffer(
    [[maybe_unused]] const TransferMetadata::BufferDesc &buffer) {
#ifdef ENABLE_MULTI_PROTOCOL
    // The RDMA transport must only bind buffers registered under the rdma
    // protocol. Device (hip) buffers alias the same GPU addresses but carry
    // no lkey/rkey, so picking one yields an empty-lkey out-of-bounds read
    // in the submit path. The !empty() guard leaves legacy single-protocol
    // descriptors (empty protocol field) unaffected.
    if (!buffer.protocol.empty() && buffer.protocol != "rdma") return false;
#endif
    return true;
}

// Translates a topology HCA index into the segment's device slot, which also
// indexes every buffer's lkey/rkey arrays. The two agree on the publishing
// side, where Topology::disableDevice() keeps indices stable. A peer, however,
// rebuilds the topology from the published matrix, which omits HCAs that
// failed to open or were disabled at runtime, so its resolve() compacts the
// indices of the HCAs after them while devices and keys keep one slot per
// context. Resolving by name keeps a selection on the NIC it names instead of
// the NIC (and keys) in the shifted slot. Negative error codes pass through.
int topologyIndexToDeviceId(const RdmaTransport::SegmentDesc *desc,
                            int topology_id) {
    if (topology_id < 0 || desc->devices.empty()) return topology_id;
    const auto &hca_list = desc->topology.getHcaList();
    const size_t index = static_cast<size_t>(topology_id);
    if (index >= hca_list.size()) return ERR_DEVICE_NOT_FOUND;
    const auto &hca = hca_list[index];
    if (index < desc->devices.size() && desc->devices[index].name == hca)
        return topology_id;
    for (size_t i = 0; i < desc->devices.size(); ++i) {
        if (desc->devices[i].name == hca) return static_cast<int>(i);
    }
    return ERR_DEVICE_NOT_FOUND;
}

int pickTopologyDevice(RdmaTransport::SegmentDesc *desc,
                       const TransferMetadata::BufferDesc &buffer,
                       uint64_t offset, std::string_view hint,
                       std::string_view local_hca, int retry_count,
                       bool by_local_hca) {
    // Drop topology candidates without valid keys for this buffer before the
    // selection rule applies. An entry that exists but has no such candidate
    // fails rather than falling back to the wildcard entry, which would leave
    // the buffer's location or the peer-affinity mapping. Topology indices
    // are translated to device slots before any key lookup.
    const std::function<bool(int)> device_filter = [desc, &buffer](int id) {
        return RdmaTransport::hasValidKeys(desc, buffer,
                                           topologyIndexToDeviceId(desc, id));
    };
    if (by_local_hca) {
        const auto location = resolveBufferLocation(buffer, offset);
        int device_id = desc->topology.selectDeviceByLocalHca(
            location, local_hca, retry_count, device_filter);
        if (device_id == ERR_DEVICE_NOT_FOUND)
            device_id = desc->topology.selectDeviceByLocalHca(
                kWildcardLocation, local_hca, retry_count, device_filter);
        return topologyIndexToDeviceId(desc, device_id);
    }

    std::string location = buffer.name;
    SegmentsLocationInfo seg_info;
    if (parseSegmentsLocation(buffer.name, seg_info)) {
        location = resolveSegmentsLocation(seg_info, buffer.length,
                                           offset - buffer.addr);
    }
    // A named hint is an explicit override: try the buffer location first,
    // then the global HCA set. Do not call the hint-taking selectDevice()
    // overload here because it applies normal selection immediately on a
    // location miss, making the wildcard attempt unreachable. A hinted HCA
    // without valid keys for the buffer is treated like an unknown hint name.
    if (!hint.empty()) {
        int device_id = topologyIndexToDeviceId(
            desc, desc->topology.getDeviceIndex(location, hint));
        if (RdmaTransport::hasValidKeys(desc, buffer, device_id))
            return device_id;
        device_id = topologyIndexToDeviceId(
            desc, desc->topology.getDeviceIndex(kWildcardLocation, hint));
        if (RdmaTransport::hasValidKeys(desc, buffer, device_id))
            return device_id;
    }

    int device_id =
        desc->topology.selectDevice(location, retry_count, device_filter);
    if (device_id == ERR_DEVICE_NOT_FOUND)
        device_id = desc->topology.selectDevice(kWildcardLocation, retry_count,
                                                device_filter);
    return topologyIndexToDeviceId(desc, device_id);
}

int selectDeviceImpl(RdmaTransport::SegmentDesc *desc, uint64_t offset,
                     size_t length, std::string_view hint,
                     std::string_view local_hca, bool by_local_hca,
                     int &buffer_id, int &device_id, int retry_count,
                     int hint_buffer_id, int hint_device_id) {
    if (desc == nullptr) return ERR_ADDRESS_NOT_REGISTERED;
    const auto &buffers = desc->buffers;

    auto try_buffer = [&](int candidate, bool allow_device_reuse) -> bool {
        if (candidate < 0 || static_cast<size_t>(candidate) >= buffers.size())
            return false;
        const auto &buffer = buffers[candidate];
        if (!isSelectableRdmaBuffer(buffer) ||
            !bufferCoversRange(buffer.addr, buffer.length, offset, length)) {
            return false;
        }
        int selected = -1;
        // Consecutive hits in the same offset-independent MR (typical GPU
        // "cuda:N" buffers) keep the previous topology pick. retry_count > 0
        // is a failover walk and must re-run selectDevice.
        if (allow_device_reuse && retry_count == 0 && hint_device_id >= 0 &&
            buffer.name.rfind(kSegmentsLocationPrefix, 0) != 0) {
            const size_t nkeys =
                by_local_hca ? buffer.lkey.size() : buffer.rkey.size();
            if (static_cast<size_t>(hint_device_id) < nkeys &&
                RdmaTransport::hasValidKeys(desc, buffer, hint_device_id)) {
                selected = hint_device_id;
            }
        }
        if (selected < 0) {
            selected = pickTopologyDevice(desc, buffer, offset, hint, local_hca,
                                          retry_count, by_local_hca);
        }
        if (selected < 0) return false;
        buffer_id = candidate;
        device_id = selected;
        return true;
    };

    if (const BufferRangeIndex *index = uniqueCoverageIndex(desc)) {
        if (try_buffer(hint_buffer_id, true)) return 0;
        const int found = index->findCovering(offset, length);
        if (found != hint_buffer_id && try_buffer(found, false)) return 0;
        return ERR_ADDRESS_NOT_REGISTERED;
    }

    for (int candidate = 0; candidate < static_cast<int>(buffers.size());
         ++candidate) {
        if (try_buffer(candidate, candidate == hint_buffer_id)) return 0;
    }
    return ERR_ADDRESS_NOT_REGISTERED;
}

// The device is within the segment and `keys` holds a nonzero key for it.
bool isKeyedDevice(
    const RdmaTransport::SegmentDesc *desc,
    const std::vector<TransferMetadata::BufferDesc::mr_key_t> &keys,
    int device_id) {
    if (device_id < 0) return false;
    const size_t id = static_cast<size_t>(device_id);
    if (!desc->devices.empty() && id >= desc->devices.size()) return false;
    return id < keys.size() && keys[id] != 0;
}

}  // namespace

bool RdmaTransport::hasValidLkey(const SegmentDesc *desc,
                                 const BufferDesc &buffer, int device_id) {
    return isKeyedDevice(desc, buffer.lkey, device_id);
}

bool RdmaTransport::hasValidRkey(const SegmentDesc *desc,
                                 const BufferDesc &buffer, int device_id) {
    return isKeyedDevice(desc, buffer.rkey, device_id);
}

bool RdmaTransport::hasValidKeys(const SegmentDesc *desc,
                                 const BufferDesc &buffer, int device_id) {
    if (buffer.lkey.empty() && buffer.rkey.empty()) return false;
    return (buffer.lkey.empty() || hasValidLkey(desc, buffer, device_id)) &&
           (buffer.rkey.empty() || hasValidRkey(desc, buffer, device_id));
}

int RdmaTransport::selectDevice(SegmentDesc *desc, uint64_t offset,
                                size_t length, std::string_view hint,
                                int &buffer_id, int &device_id, int retry_count,
                                int hint_buffer_id, int hint_device_id) {
    return selectDeviceImpl(desc, offset, length, hint, {}, false, buffer_id,
                            device_id, retry_count, hint_buffer_id,
                            hint_device_id);
}

int RdmaTransport::selectDeviceByLocalHca(SegmentDesc *desc, uint64_t offset,
                                          size_t length,
                                          std::string_view local_hca,
                                          int &buffer_id, int &device_id,
                                          int retry_count, int hint_buffer_id,
                                          int hint_device_id) {
    return selectDeviceImpl(desc, offset, length, {}, local_hca, true,
                            buffer_id, device_id, retry_count, hint_buffer_id,
                            hint_device_id);
}

int RdmaTransport::selectDevice(SegmentDesc *desc, uint64_t offset,
                                size_t length, int &buffer_id, int &device_id,
                                int retry_count, int hint_buffer_id,
                                int hint_device_id) {
    return selectDevice(desc, offset, length, "", buffer_id, device_id,
                        retry_count, hint_buffer_id, hint_device_id);
}
}  // namespace mooncake
