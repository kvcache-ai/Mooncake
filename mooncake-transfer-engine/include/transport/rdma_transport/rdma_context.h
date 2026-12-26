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

#ifndef RDMA_CONTEXT_H
#define RDMA_CONTEXT_H

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <infiniband/verbs.h>

#ifdef USE_MLX5DV
#include <infiniband/mlx5dv.h>
#endif

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>

#include "common.h"
#include "rdma_gid_probe.h"
#include "rdma_transport.h"
#include "transport/rdma_transport/connect_pause_tracker.h"
#include "transport/transport.h"

namespace mooncake {

// The historical Mooncake value for outstanding RDMA READ/atomic operations
// per QP (the IB default most HCAs advertise).
constexpr int kIdealRdAtomicDepth = 16;

// Program a QP's RD-atomic depth from the device's advertised limit. Capped at
// kIdealRdAtomicDepth to preserve the previous behaviour on HCAs that support
// more, and floored at 1 so a device that reports 0 (no single-sided READ
// support) fails loudly in ibv_modify_qp() instead of silently on every later
// READ.
inline int clampRdAtomicDepth(int device_max) {
    if (device_max <= 0) return 1;
    return device_max < kIdealRdAtomicDepth ? device_max : kIdealRdAtomicDepth;
}

// Resolve a QP's RD-atomic depth from an operator request (MC_MAX_RD_ATOMIC /
// MC_MAX_DEST_RD_ATOMIC) and the device's advertised limit.  requested <= 0
// means "not set" and keeps the clampRdAtomicDepth() default.  Otherwise the
// request is honored up to the device limit (floored at 1 as above), so it may
// lower the depth below kIdealRdAtomicDepth or raise it up to the device max.
inline int resolveRdAtomicDepth(int requested, int device_max) {
    if (requested <= 0) return clampRdAtomicDepth(device_max);
    int cap = device_max <= 0 ? 1 : device_max;
    return requested < cap ? requested : cap;
}

class RdmaEndPoint;
class RdmaDcContext;
class RdmaTransport;
class RdmaContextTestPeer;
class WorkerPool;
class EndpointStore;

// The peer buffer and HCA that submitPostSend() used last. Passing it to every
// submitPostSend() of one submission keeps later flushes to that buffer on the
// same HCA.
struct LastPeerDevice {
    Transport::SegmentID target_id = static_cast<Transport::SegmentID>(-1);
    int buffer_id = -1;
    int device_id = -1;
};

// Enum to represent the network state of the GID found
enum class GidNetworkState {
    GID_WITH_NETWORK = 0,     // Found a GID with network device (best choice)
    GID_WITHOUT_NETWORK = 1,  // Found a GID without network device
    GID_NOT_FOUND = 2         // No suitable GID found
};

struct GidSelectionSnapshot {
    std::string gid;
    int gid_index = -1;
};

enum class GidRefreshResult {
    UNCHANGED = 0,
    CHANGED = 1,
    FAILED = 2,
};

struct RdmaCq {
    RdmaCq() : native(nullptr), outstanding(0) {}
    RdmaCq(const RdmaCq &) = delete;
    RdmaCq &operator=(const RdmaCq &) = delete;
    RdmaCq(RdmaCq &&other) noexcept
        : native(other.native),
          outstanding(other.outstanding.load(std::memory_order_relaxed)) {
        other.native = nullptr;
    }
    RdmaCq &operator=(RdmaCq &&) = delete;

    ibv_cq *native;
    std::atomic<int> outstanding;
};

struct MemoryRegionMeta {
    // mr->addr is not set to starting address for iova based mr. Therefore we
    // track it ourselves.
    void *addr;
    size_t length;
    struct ibv_mr *mr;
};

// A dma_buf handle exported once for a buffer and shared across every NIC's
// registration of that buffer. Exporting a single fd (instead of one per NIC)
// collapses the per-NIC dma_buf objects into one kernel object, so the GPU
// driver reserves a single BAR1 window for the buffer rather than one window
// per NIC. Host memory (and the nvidia-peermem path) yields kHostReg with no
// fd, taking the plain ibv_reg_mr path.
struct DmabufExport {
    enum class Method { kHostReg, kDmabufReg };
    Method method = Method::kHostReg;
    int fd = -1;          // live dma_buf fd; -1 when not applicable
    uint64_t offset = 0;  // offset of addr within the exported allocation
    // sysfs PCI root of the GPU owning the memory ("pci0009:00"); empty when
    // unknown. Data Direct registration is only possible on NICs whose Data
    // Direct function sits under the same root.
    std::string pci_root;
    // HIP: the exported allocation and the GPU that owns it.
    void *alloc_base = nullptr;
    int device = -1;
};

// RdmaContext represents the set of resources controlled by each local NIC,
// including Memory Region, CQ, EndPoint (QPs), etc.
class RdmaContext {
   public:
    friend class RdmaContextTestPeer;
    friend class WorkerPool;
    friend class RdmaEndPoint;
    friend class RdmaDcContext;
    friend class RdmaTransport;

    RdmaContext(RdmaTransport &engine, const std::string &device_name);

    ~RdmaContext();

    int construct(size_t num_cq_list = 1, size_t num_comp_channels = 1,
                  uint8_t port = 1, int gid_index = -1, size_t max_cqe = 4096,
                  int max_endpoints = 256);

   private:
    int deconstruct();

   public:
    // Memory Region Management
    int registerMemoryRegion(void *addr, size_t length, int access);

    // Shared-fd variant: the caller exports a single dma_buf fd for the buffer
    // via exportDmabuf(), passes the same handle to every NIC's registration,
    // then closes the fd once via closeDmabufExport() AFTER all registrations
    // have completed. This keeps one dma_buf object alive across all NICs so
    // the GPU driver reserves a single BAR1 window for the buffer.
    int registerMemoryRegion(void *addr, size_t length, int access,
                             const DmabufExport &exp);

    // Exports a single dma_buf fd covering [addr, addr + length). GPU device
    // memory yields kDmabufReg with a live fd; host memory and the
    // nvidia-peermem path yield kHostReg with no fd. Any fd placed in out.fd
    // MUST be closed by the caller (via closeDmabufExport) AFTER every
    // registerMemoryRegion() call consuming it has returned — each successful
    // registration takes its own reference, so closing earlier would invalidate
    // the fd for the remaining NICs.
    // `length` is the length of the whole buffer the caller is going to
    // register (chunked registrations derive their own offset from out.offset),
    // and is used to guarantee the exported dma_buf really covers that range —
    // see the VMM note in exportDmabuf().
    static int exportDmabuf(void *addr, size_t length, DmabufExport &out);

    // Closes the fd held by a DmabufExport, if any. Idempotent.
    static void closeDmabufExport(DmabufExport &exp);

    int unregisterMemoryRegion(void *addr);

    int preTouchMemory(void *addr, size_t length);

    uint32_t rkey(void *addr);

    uint32_t lkey(void *addr);

   private:
    int registerMemoryRegionInternal(void *addr, size_t length, int access,
                                     const DmabufExport &exp,
                                     MemoryRegionMeta &mrMeta);

    // True when this NIC can register the exported GPU memory through Data
    // Direct: its Data Direct function and the GPU share a PCI root, or the
    // pairing is unknown (no sysfs path from libmlx5, no GPU root recorded).
    // Logs the first mismatch per NIC.
    bool dataDirectPairedWith(const DmabufExport &exp);

    using MemoryRegionMap = std::map<uintptr_t, MemoryRegionMeta>;

    MemoryRegionMap::iterator findMemoryRegionContaining(uintptr_t addr);

    MemoryRegionMap::const_iterator findMemoryRegionContaining(
        uintptr_t addr) const;

   public:
    bool active() const { return active_.load(std::memory_order_acquire); }

    void set_active(bool flag) {
        active_.store(flag, std::memory_order_release);
    }

   public:
    bool nativeNotifyEnabled() const { return native_notify_enabled_; }
    bool dcEnabled() const;
    RdmaDcContext *dcContext() const { return dc_context_.get(); }
    uint32_t dctNum() const;
    uint64_t dcKey() const;

    // Non-blocking completion channel of the notification CQs: notify_cq_
    // here and the CtrlChannel CQs of rdma_twosided. Their workers sleep on
    // its fd. Null when notifications are off or it could not be created;
    // the workers then poll.
    ibv_comp_channel *notifyChannel() const { return notify_channel_; }
    // Acknowledges the events queued on notifyChannel().
    void ackNotifyEvents();

    // EndPoint Management
    std::shared_ptr<RdmaEndPoint> endpoint(const std::string &peer_nic_path);
    std::shared_ptr<RdmaEndPoint> endpoint(const std::string &peer_nic_path,
                                           int cq_index);
    std::shared_ptr<RdmaEndPoint> findEndpoint(
        const std::string &peer_nic_path);

    std::shared_ptr<RdmaEndPoint> getEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr);

    int deleteEndpoint(const std::string &peer_nic_path);
    int deleteEndpointByPtr(const RdmaEndPoint *endpoint_ptr);

    // Active-connect circuit-breaker. After deleteEndpointByPtr tears an
    // endpoint down, active reconnection to that peer's address is paused for
    // globalConfig().conn_pause_ttl_ms so the CQ poller isn't blocked
    // re-handshaking a likely-gone peer. Entries expire (lazily on
    // isConnectPaused, and via pruneConnectPause from the monitor tick). All
    // no-ops when the TTL is 0. Keyed by peer server name (the peer IP).
    void pauseConnect(const std::string &peer_nic_path);
    bool isConnectPaused(const std::string &peer_nic_path);
    void pruneConnectPause();

    // Drain the endpoint store's waiting list. Safe to call on any thread;
    // intended to be invoked periodically from monitorWorker so reclaim is
    // not gated on new endpoint insertions (which can stall under failure
    // load while evictions/deletions continue). See issue #1845.
    void reclaimEndpoints();

    // Number of endpoints awaiting reclaim. For tests and operator
    // observability.
    size_t waitingListSize() const;

    // Test-only: push a pre-constructed endpoint into the store's
    // waiting_list_ so the reclaim path can be exercised without standing up
    // a real RDMA QP.
    void testOnlyInsertWaiting(std::shared_ptr<RdmaEndPoint> ep);

    int disconnectAllEndpoints();

    // Get the total number of QPs across all endpoints in this context
    size_t getTotalQPNumber() const;

   public:
    // Device name, such as `mlx5_3`
    std::string deviceName() const { return device_name_; }

    // NIC Path, such as `192.168.3.76@mlx5_3`
    std::string nicPath() const;

   public:
    uint32_t lid() const { return lid_; }

    std::string gid() const;

    GidSelectionSnapshot gidSelection() const;

    int gidIndex() const;

    bool autoGidSelectionEnabled() const { return auto_gid_selection_enabled_; }

    PeerAutoGidSelection preparePeerGidSelection(
        const std::string &peer_nic_path,
        std::string_view auto_gid_reprobe_from = {});

    void requestPeerGidAdvance(const std::string &peer_nic_path);

    AutoGidDataPathAction recordAutoGidCompletion(
        const std::string &peer_nic_path, const AutoGidDataPathAttempt &attempt,
        bool success);

    void rememberPeerAdvertisedGid(const std::string &peer_nic_path,
                                   std::string_view peer_gid);

    uint64_t allocateEndpointId() {
        return next_endpoint_id_.fetch_add(1, std::memory_order_relaxed);
    }

    // Refresh the runtime GID after IBV_EVENT_GID_CHANGE. Auto-GID mode uses
    // the same candidate filtering/ranking as initial device open; explicit
    // MC_GID_INDEX keeps the configured index and refreshes only its value.
    GidRefreshResult refreshCurrentGid(std::string *previous_gid = nullptr,
                                       std::string *next_gid = nullptr);

    // Read the port's current state from the hardware. The monitor worker
    // polls this for event-disabled contexts so a link that came back without
    // a usable IBV_EVENT_PORT_ACTIVE is still noticed. Returns -1 and leaves
    // *state untouched if no device is open or the query fails.
    int queryPortState(ibv_port_state *state) const;

    ibv_context *context() const { return context_; }

    RdmaTransport &engine() const { return engine_; }

    ibv_pd *pd() const { return pd_; }

    uint8_t portNum() const { return port_; }

    uint8_t numLagPorts() const { return num_lag_ports_; }

    int activeSpeed() const { return active_speed_; }
    int activeWidth() const { return active_width_; }

    // Member ports behind this device and one member's line rate, read from
    // sysfs at open. A bonded RoCE device reports its slaves; anything else
    // reports one member. The rate is 0 when the driver does not publish it,
    // and callers then plan without it rather than guessing.
    uint32_t linkMembers() const { return link_members_; }
    double linkMemberGbitps() const { return link_member_gbitps_; }

    // Device QP budget, so spending more pairs per endpoint can be paid for by
    // caching fewer endpoints instead of running the device out of QPs.
    int maxQpTotal() const { return max_qp_total_; }

    ibv_mtu activeMTU() const { return active_mtu_; }

    // Per-NIC outstanding RD-atomic depths, derived from this device's
    // ibv_device_attr so a slower NIC on a heterogeneous host cannot cap the
    // QPs of the faster ones.
    int maxQpRdAtom() const { return max_qp_rd_atom_; }
    int maxQpInitRdAtom() const { return max_qp_init_rd_atom_; }

    ibv_comp_channel *compChannel();

    int compVector();

    int eventFd() const { return event_fd_; }

    ibv_cq *cq(int cq_index);

    std::atomic<int> *cqOutstandingCount(int cq_index) {
        return &cq_list_[cq_index].outstanding;
    }

    int cqCount() const { return cq_list_.size(); }
    int postingThreadForPeer(const std::string &peer_nic_path) const;
    int cqIndexForPostingThread(int thread_id) const;
    int cqIndexForPeer(const std::string &peer_nic_path) const;
    int transferWorkerCount() const { return transfer_worker_count_; }
    std::unique_lock<std::mutex> lockEndpointLifecycle(
        const std::string &peer_nic_path) const;
    std::vector<std::unique_lock<std::mutex>> lockAllEndpointLifecycles() const;

    int poll(int num_entries, ibv_wc *wc, int cq_index = 0);

    int socketId();

    // False when the HCA reports IBV_ATOMIC_NONE. Data QPs then omit
    // IBV_ACCESS_REMOTE_ATOMIC. Mooncake's host path only posts RDMA
    // READ/WRITE, so this does not change the transfer protocol.
    bool supportsRdmaAtomic() const { return supports_rdma_atomic_; }

   private:
    int openRdmaDevice(const std::string &device_name, uint8_t port,
                       int gid_index);

    int joinNonblockingPollList(int event_fd, int data_fd);

    GidNetworkState findBestGidIndex(const std::string &device_name,
                                     struct ibv_context *context,
                                     ibv_port_attr &port_attr, uint8_t port,
                                     int &gid_index);

    std::vector<AutoGidCandidate> queryAutoGidCandidates() const;

   public:
    int submitPostSend(const std::vector<Transport::Slice *> &slice_list,
                       LastPeerDevice *last_peer = nullptr);

    void trackPostedSlices(const std::vector<Transport::Slice *> &slice_list,
                           size_t first, size_t count);
    void untrackPostedSlices(const std::vector<Transport::Slice *> &slice_list,
                             size_t first, size_t count);

   private:
    const std::string device_name_;
    RdmaTransport &engine_;

    ibv_context *context_ = nullptr;
    ibv_pd *pd_ = nullptr;
    // PCI root of this NIC's Data Direct function, resolved once on first
    // Data Direct registration; empty when the NIC has none.
    std::once_flag data_direct_root_once_;
    std::string data_direct_root_;
    std::atomic<bool> data_direct_mismatch_logged_{false};
    uint64_t max_mr_size;
    int event_fd_ = -1;

    size_t num_comp_channel_ = 0;
    ibv_comp_channel **comp_channel_ = nullptr;

    uint8_t port_ = 0;
    bool supports_rdma_atomic_ = true;
    uint32_t lid_ = 0;
    int gid_index_ = -1;
    int active_speed_ = -1;
    int active_width_ = 1;
    ibv_mtu active_mtu_;
    uint8_t num_lag_ports_ = 0;  // 0/1 = not in LAG; ≥2 = LAG active
    uint32_t link_members_ = 1;
    double link_member_gbitps_ = 0.0;
    int max_qp_total_ = 0;
    int max_qp_rd_atom_ = kIdealRdAtomicDepth;
    int max_qp_init_rd_atom_ = kIdealRdAtomicDepth;
    ibv_gid gid_;
    mutable std::mutex gid_lock_;
    mutable std::mutex gid_reprobe_lock_;
    bool auto_gid_selection_enabled_ = false;
    PeerAutoGidStateTable peer_auto_gid_states_;
    std::atomic<uint64_t> next_endpoint_id_{1};

    RWSpinlock memory_regions_lock_;
    MemoryRegionMap memory_region_map_;
    std::vector<RdmaCq> cq_list_;

    std::shared_ptr<EndpointStore> endpoint_store_;
    bool native_notify_enabled_ = false;
    std::mutex notify_mutex_;
    // One fixed-size notification CQ per device, separate from the data CQs.
    ibv_cq *notify_cq_ = nullptr;
    ibv_comp_channel *notify_channel_ = nullptr;
    std::unordered_map<uint32_t, std::weak_ptr<RdmaEndPoint>> notify_endpoints_;
    void registerNotifyQp(uint32_t qp_num,
                          const std::weak_ptr<RdmaEndPoint> &endpoint);
    void unregisterNotifyQp(uint32_t qp_num);
    int pollNotificationCq();
    // Acknowledges the queued events and requests one on notifyChannel() for
    // the next completion of notify_cq_.
    bool armNotificationCq();
    void dispatchNotificationCompletion(
        const ibv_wc &wc, std::vector<TransferMetadata::NotifyDesc> &received);

    // Active-connect circuit-breaker (keyed by peer server name).
    ConnectPauseTracker connect_pause_;

    std::vector<std::thread> background_thread_;
    std::atomic<bool> threads_running_;

    std::atomic<int> next_comp_channel_index_;
    std::atomic<int> next_comp_vector_index_;

    int transfer_worker_count_ = 0;
    std::vector<std::unique_ptr<std::mutex>> endpoint_lifecycle_locks_;

    std::shared_ptr<WorkerPool> worker_pool_;
    std::unique_ptr<RdmaDcContext> dc_context_;

    std::atomic<bool> active_;
};

}  // namespace mooncake

#endif  // RDMA_CONTEXT_H
