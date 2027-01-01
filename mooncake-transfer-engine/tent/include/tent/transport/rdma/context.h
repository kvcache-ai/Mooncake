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

#ifndef TENT_CONTEXT_H
#define TENT_CONTEXT_H

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <infiniband/verbs.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cq.h"
#include "params.h"
#include "ibv_loader.h"
#include "rdma_transport.h"
#include "tent/common/status.h"
#include "tent/runtime/platform.h"

namespace mooncake {
namespace tent {

// Historical default for the configured QP depth. An explicit setting may be
// higher; the device limit is applied separately.
constexpr int kIdealRdAtomicDepth = 16;

class RdmaCQ;
class RdmaEndPoint;
class EndpointStore;
class RdmaTransport;

struct RdmaAddressSnapshot {
    uint32_t lid = 0;
    std::string gid;
    int gid_index = -1;
};

enum class RdmaAddressRefreshResult {
    UNCHANGED = 0,
    CHANGED = 1,
    FAILED = 2,
};

class RdmaContext {
    friend class RdmaCQ;
    friend class RdmaEndPoint;
    friend class RdmaContextTestPeer;

   public:
    RdmaContext(RdmaTransport &transport);

    ~RdmaContext();

    int construct(const std::string &device_name,
                  std::shared_ptr<RdmaParams> params);

   public:
    int enable();

    int disable();

    int pause();

    int resume();

    // Evict all cached endpoints so they are rebuilt with fresh QPs.
    // Called on port recovery (IBV_EVENT_PORT_ACTIVE): QPs that entered
    // IBV_QPS_ERR while the link was down are stale and must be torn down.
    void evictEndpoints();

    enum DeviceStatus {
        DEVICE_UNINIT,
        DEVICE_DISABLED,
        DEVICE_ENABLED,
        DEVICE_PAUSED
    };

    DeviceStatus status() const { return status_; }

   public:
    using MemReg = void *;

    struct HugeTlbRange {
        uintptr_t begin = 0;
        uintptr_t end = 0;
    };

    // Registers [addr, addr+length). Device memory that the platform can
    // export as a dma-buf is registered with ibv_reg_dmabuf_mr when the verbs
    // library provides it, so the NIC targets device memory directly;
    // everything else goes through ibv_reg_mr. A host sub-range inside a
    // HugeTLB mapping is retried widened to its enclosing huge pages when
    // ibv_reg_mr returns EINVAL. Returns nullptr on failure (including a
    // failed dma-buf registration of an exportable buffer, which makes the
    // caller drop RDMA for that buffer and stage instead).
    // A shared export is borrowed; its owner closes it after all NICs finish.
    // An empty shared export skips export and uses the ordinary MR path.
    MemReg registerMemReg(void *addr, size_t length, int access,
                          const DmabufExport *shared_export = nullptr);

    Status exportDmabuf(void *addr, size_t length, DmabufExport &out) {
        return dmabuf_exporter_
                   ? dmabuf_exporter_(addr, length, out)
                   : Platform::getLoader().exportDmabuf(addr, length, out);
    }

    // True when this context can register dma-buf exported device memory.
    bool supportsDmabuf() const { return verbs_.ibv_reg_dmabuf_mr != nullptr; }

    // Hook used by tests to replace Platform::getLoader().exportDmabuf.
    using DmabufExporter =
        std::function<Status(void *, size_t, DmabufExport &)>;
    void setDmabufExporter(DmabufExporter exporter) {
        dmabuf_exporter_ = std::move(exporter);
    }

    // Hook used by tests to replace /proc/self/smaps HugeTLB detection.
    using HugeTlbRangeDetector = std::function<std::optional<HugeTlbRange>(
        uintptr_t begin, uintptr_t end)>;
    void setHugeTlbRangeDetector(HugeTlbRangeDetector detector) {
        huge_tlb_range_detector_ = std::move(detector);
    }

    // Warm up RDMA MR registration by temporarily registering/deregistering.
    // This targets RDMA driver-side pinning/metadata and differs from CPU
    // prefault (madvise/mlock/touch) used before NUMA probing.
    int warmupMrRegistration(void *addr, size_t length);

    int unregisterMemReg(MemReg id);

    const std::pair<uint32_t, uint32_t> queryMemRegKey(MemReg id) const {
        auto entry = (ibv_mr *)id;
        return {entry->lkey, entry->rkey};
    }

    std::shared_ptr<EndpointStore> endpointStore() { return endpoint_store_; }

    const std::string name() const { return device_name_; }

   public:
    // Take lid/gid/index under one lock so a bootstrap never mixes values from
    // two address generations while the monitor thread refreshes the port.
    RdmaAddressSnapshot address() const;

    uint32_t lid() const { return address().lid; }

    std::string gid() const { return address().gid; }

    int gidIndex() const { return address().gid_index; }

    // Re-query the port's LID and GID. Auto-GID mode repeats the initial
    // selection; an explicit gid_index keeps that index and refreshes its
    // value. The new address is published before it becomes visible locally.
    RdmaAddressRefreshResult refreshAddress(
        RdmaAddressSnapshot *previous = nullptr,
        RdmaAddressSnapshot *current = nullptr);

    ibv_context *nativeContext() const { return native_context_; }

    ibv_pd *nativePD() const { return native_pd_; }

    // The one port this context opened; 0 for a slot that never constructed.
    uint8_t portNum() const { return params_ ? params_->device.port : 0; }

    // Port speed in Gbps: the effective speed from ibv_query_port_speed()
    // where the library provides it (LAG-aware), otherwise the negotiated
    // link rate. 0 when neither could be determined.
    double linkSpeedGbps() const;

    // Re-read the port's negotiated speed and width from the hardware, so
    // linkSpeedGbps() reflects a renegotiated link. Called from the monitor
    // thread on IBV_EVENT_PORT_ACTIVE / IBV_EVENT_DEVICE_SPEED_CHANGE.
    // Returns -1 and leaves the cached values untouched if no device is
    // open or the query fails.
    int refreshPortAttributes();

    // Read the port's current state from the hardware. The monitor thread
    // polls this for paused contexts so a link that came back without a
    // usable IBV_EVENT_PORT_ACTIVE is still noticed. Deliberately leaves the
    // cached speed/width alone: refreshLinkSpeed() diffs against them, so
    // refreshing here would hide a renegotiated rate from the selector.
    // Returns -1 and leaves *state untouched if no device is open or the
    // query fails.
    int queryPortState(ibv_port_state *state) const;

    int eventFd() const { return event_fd_; }

    RdmaCQ *cq(int index);

    int cqCount() const { return params_->device.num_cq_list; }

    RdmaParams &params() const { return *params_.get(); }

    // True while linkSpeedGbps() is derived from ibv_query_port_speed()
    // rather than the encoded speed x width.
    bool effectiveSpeedKnown() const {
        return effective_speed_mbps_.load(std::memory_order_relaxed) > 0;
    }

    // ibv_query_port_speed() errors since the device was opened. The verb
    // being absent, or reporting 0, is not an error.
    uint64_t effectiveSpeedQueryFailures() const {
        return effective_speed_query_failures_.load(std::memory_order_relaxed);
    }

    // PCIe Relaxed Ordering support
    bool isRelaxedOrderingEnabled() const { return relaxed_ordering_enabled_; }

    // False when the HCA reports IBV_ATOMIC_NONE. Host data QPs then omit
    // IBV_ACCESS_REMOTE_ATOMIC. Transfers stay RDMA READ/WRITE.
    bool supportsRdmaAtomic() const { return supports_rdma_atomic_; }

    // min(configured depth, this NIC's real max_qp_rd_atom). Explicit 0 stays
    // 0. A non-positive device report is floored at 1 so ibv_modify_qp() fails
    // at setup instead of every later READ.
    uint8_t clampDestRdAtomic(uint8_t requested) const {
        return clampRdAtomicRequest(requested, max_qp_rd_atom_);
    }

    uint8_t clampInitRdAtomic(uint8_t requested) const {
        return clampRdAtomicRequest(requested, max_qp_init_rd_atom_);
    }

    // Notification CQ (dedicated for notification QPs)
    RdmaCQ *notifyCq() { return notify_cq_; }

    int notifyEventFd() const;
    bool armNotifyCq();
    void consumeNotifyEvents();

   private:
    static uint8_t clampRdAtomicRequest(uint8_t requested, int device_max) {
        if (requested == 0) return 0;
        if (device_max <= 0) return 1;
        if (static_cast<int>(requested) > device_max)
            return static_cast<uint8_t>(device_max);
        return requested;
    }

    // Ask libibverbs for fork protection, once per process. A failure is
    // logged and the context goes on: kernels with copy-on-fork support do
    // not need it (ibv_is_fork_initialized() reports IBV_FORK_UNNEEDED), yet
    // ibv_fork_init() still returns EINVAL there once any memory region has
    // been registered in the process. The classic engine handles it the same
    // way.
    static void initForkCompatibility(const IbvSymbols &verbs);

    static std::optional<HugeTlbRange> enclosingHugeTlbRange(uintptr_t begin,
                                                             uintptr_t end);
    static std::optional<HugeTlbRange> findEnclosingHugeTlbRange(
        std::istream &smaps, uintptr_t begin, uintptr_t end);

    int openDevice(const std::string &device_name, uint8_t port);
    // Decode one ibv_query_port result into active_speed_/active_width_.
    void recordPortSpeed(const ibv_port_attr &port_attr);
    // Ask ibv_query_port_speed() for the effective speed when the library
    // has it; records 0 when the verb is absent or reports nothing, so
    // linkSpeedGbps() falls back. A verb *error* keeps the last known value
    // instead: on a degraded LAG, falling back would briefly restore the
    // higher encoded rate. Failures are counted and logged on transition.
    void queryEffectiveSpeed();

    // Release every resource currently owned by this context. This is
    // intentionally state-independent so it can clean up a partially completed
    // enable() and can safely be retried.
    void cleanupResources();

   private:
    // initialized during ctor, will never be changed during the context's
    // lifecycle
    RdmaTransport &transport_;
    std::string device_name_;
    std::shared_ptr<RdmaParams> params_;
    std::atomic<DeviceStatus> status_;

    // initialized during enable() and destroyed during disable()
    ibv_context *native_context_ = nullptr;
    ibv_pd *native_pd_ = nullptr;
    int event_fd_ = -1;

    size_t num_comp_channel_ = 0;
    std::vector<ibv_comp_channel *> comp_channel_;

    // The monitor thread may refresh these while bootstrap handlers read
    // them. address_mutex_ keeps each lid/gid/index snapshot self-consistent;
    // address_refresh_mutex_ serializes hardware reprobes and publication.
    mutable std::mutex address_mutex_;
    std::mutex address_refresh_mutex_;
    uint32_t lid_ = 0;
    // Set by openDevice() and refreshed by refreshPortAttributes() on the
    // monitor thread. Today every runtime reader is that same thread;
    // atomic so a reader added elsewhere stays well-defined.
    std::atomic<int> active_speed_{0};
    std::atomic<int> active_width_{0};
    // From ibv_query_port_speed(), converted to Mb/s; 0 = unavailable.
    std::atomic<uint64_t> effective_speed_mbps_{0};
    std::atomic<uint64_t> effective_speed_query_failures_{0};
    // Whether the last query errored; drives the transition logging.
    std::atomic<bool> effective_speed_query_failing_{false};
    bool supports_rdma_atomic_ = true;
    int max_qp_rd_atom_ = kIdealRdAtomicDepth;
    int max_qp_init_rd_atom_ = kIdealRdAtomicDepth;
    int gid_index_ = -1;
    ibv_gid gid_;

    std::mutex mr_set_mutex_;
    std::unordered_set<ibv_mr *> mr_set_;
    // MRs created via ibv_reg_dmabuf_mr. They map no host VMA, so
    // unregisterMemReg must not madvise() their range. Guarded by
    // mr_set_mutex_.
    std::unordered_set<ibv_mr *> dmabuf_mr_set_;
    // Live widened HugeTLB host MR ranges (begin -> end), all live plain host
    // MRs keyed by MR pointer, and short-lived reservations for plain host and
    // widened registrations in flight. A widened MR covers whole huge pages,
    // and ibv_dereg_mr() restores fork state over that full range; overlapping
    // another live HugeTLB MR would therefore make the still-registered range
    // fork-visible. These are guarded by mr_set_mutex_, which is never held
    // across ibv_reg_mr().
    std::map<uintptr_t, uintptr_t> hugetlb_widened_ranges_;
    std::unordered_map<ibv_mr *, std::pair<uintptr_t, uintptr_t>>
        host_mr_ranges_;
    std::vector<std::pair<uintptr_t, uintptr_t>> host_reg_inflight_;
    std::vector<std::pair<uintptr_t, uintptr_t>> hugetlb_widen_inflight_;
    DmabufExporter dmabuf_exporter_;
    HugeTlbRangeDetector huge_tlb_range_detector_;

    std::shared_ptr<EndpointStore> endpoint_store_;
    std::vector<RdmaCQ *> cq_list_;

    // Dedicated CQ for notification QPs (one per device)
    RdmaCQ *notify_cq_ = nullptr;
    ibv_comp_channel *notify_comp_channel_ = nullptr;

    // PCIe Relaxed Ordering support
    bool relaxed_ordering_enabled_ = false;

    // The context's own copy of the loader's verbs table (copied once at
    // construction, read-only afterwards). A copy rather than a reference so
    // tests can substitute individual entries and drive the port-attribute
    // and event paths without an RNIC.
    IbvSymbols verbs_;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_CONTEXT_H
