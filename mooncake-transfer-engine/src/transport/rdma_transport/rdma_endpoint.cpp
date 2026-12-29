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

#include "transport/rdma_transport/rdma_endpoint.h"

#ifdef WITH_METRICS
#include "rail_metrics.h"
#endif

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <cstring>
#include <cerrno>
#include <cstddef>
#include <chrono>
#include <thread>
#include <sstream>
#include <utility>
#include <vector>

#ifdef USE_MLX5DV
#include <infiniband/mlx5dv.h>
#endif
#ifdef USE_SHCA
#include <infiniband/shca_17b_types.h>
#endif

#include "common.h"
#include "config.h"
#include "transport/rdma_transport/rdma_gid_probe.h"

namespace mooncake {
constexpr uint8_t kMaxHopLimit = 16;
constexpr uint8_t kRetryCount = 7;

static void fillLocalHandshakeDesc(RdmaContext &context,
                                   const std::string &peer_nic,
                                   const std::vector<uint32_t> &qp_num,
                                   const PeerAutoGidSelection &gid_selection,
                                   RdmaEndPoint::HandShakeDesc &local_desc) {
    local_desc.local_nic_path = context.nicPath();
    local_desc.local_lid = context.lid();
    local_desc.local_gid = gid_selection.selection.gid;
    local_desc.peer_nic_path = peer_nic;
    local_desc.qp_num = qp_num;
    local_desc.ready_ack = false;
    local_desc.ready_ack_supported = true;
    local_desc.auto_gid_reprobe_from = gid_selection.auto_gid_reprobe_from;
    local_desc.reply_msg.clear();
}

static std::string qpListToString(const std::vector<uint32_t> &qp_num) {
    std::ostringstream oss;
    oss << "[";
    for (size_t i = 0; i < qp_num.size(); ++i) {
        if (i) oss << ",";
        oss << qp_num[i];
    }
    oss << "]";
    return oss.str();
}

static std::string gidToString(const ibv_gid &gid) {
    char buffer[48];
    snprintf(buffer, sizeof(buffer),
             "%02x:%02x:%02x:%02x:%02x:%02x:%02x:%02x:"
             "%02x:%02x:%02x:%02x:%02x:%02x:%02x:%02x",
             gid.raw[0], gid.raw[1], gid.raw[2], gid.raw[3], gid.raw[4],
             gid.raw[5], gid.raw[6], gid.raw[7], gid.raw[8], gid.raw[9],
             gid.raw[10], gid.raw[11], gid.raw[12], gid.raw[13], gid.raw[14],
             gid.raw[15]);
    return buffer;
}

RdmaEndPoint::RdmaEndPoint(RdmaContext &context)
    : context_(context),
      endpoint_id_(context.allocateEndpointId()),
      status_(INITIALIZING),
      qp_generation_(0),
      has_connected_(false),
      ready_wait_start_ts_(0),
      wr_depth_list_(nullptr),
      active_(true),
      cq_(nullptr),
      cq_outstanding_(nullptr) {}

RdmaEndPoint::~RdmaEndPoint() {
    // In normal flow, beginDestroy()+finishDestroy() should have been
    // called already via endpoint_store. This is a fallback for abnormal
    // shutdown (e.g., process exit). Keyed on wr_depth_list_ as well:
    // construct() allocates it even for a zero-QP endpoint, whose qp_list_
    // is empty, and skipping deconstructLocked() would leak it.
    if (!qp_list_.empty() || wr_depth_list_ || notify_.res) {
        RWSpinlock::WriteGuard guard(lock_);
        // If the notification QP or a registration outlives this,
        // ~NotifyResources keeps the buffers.
        deconstructLocked();
    }
}

int RdmaEndPoint::construct(ibv_cq *cq, size_t num_qp_list,
                            size_t max_sge_per_wr, size_t max_wr_depth,
                            size_t max_inline_bytes) {
    if (status_.load(std::memory_order_relaxed) != INITIALIZING) {
        LOG(ERROR) << "Endpoint has already been constructed";
        return ERR_ENDPOINT;
    }

    qp_list_.resize(num_qp_list);
    cq_ = cq;
    cq_outstanding_ = static_cast<std::atomic<int> *>(cq->cq_context);

    max_wr_depth_ = (int)max_wr_depth;
    max_sge_per_wr_ = max_sge_per_wr;
    max_inline_bytes_ = max_inline_bytes;

    wr_depth_list_ = new std::atomic<int>[num_qp_list]();
    if (!wr_depth_list_) {
        LOG(ERROR) << "Failed to allocate memory for work request depth list";
        return ERR_MEMORY;
    }
    posted_fifo_.assign(num_qp_list, {});
    for (size_t i = 0; i < num_qp_list; ++i) {
        wr_depth_list_[i].store(0, std::memory_order_relaxed);
        ibv_qp_init_attr attr;
        memset(&attr, 0, sizeof(attr));
        attr.send_cq = cq;
        attr.recv_cq = cq;
        attr.sq_sig_all = false;
        attr.qp_type = IBV_QPT_RC;
        attr.qp_context = this;
        attr.cap.max_send_wr = max_wr_depth;
        // These QPs only carry one-sided READ/WRITE and never post a receive,
        // so MC_MAX_RECV_WR may shrink the unused receive queue.
        const size_t max_recv_wr = globalConfig().max_recv_wr;
        attr.cap.max_recv_wr = max_recv_wr ? max_recv_wr : max_wr_depth;
        attr.cap.max_send_sge = attr.cap.max_recv_sge = max_sge_per_wr;
        attr.cap.max_inline_data = max_inline_bytes;
        qp_list_[i] = ibv_create_qp(context_.pd(), &attr);
        if (!qp_list_[i]) {
            PLOG(ERROR) << "Failed to create QP";
            return ERR_ENDPOINT;
        }
    }

    // deconstructLocked() leaves an error that stops a notification QP still
    // being created. Only an endpoint that never connected is constructed
    // again, and it starts clean.
    {
        auto &s = notify_;
        std::lock_guard<std::mutex> guard(s.mutex);
        s.error = 0;
        s.connected = s.send_ready = s.reconnect_needed = false;
        s.pending = s.next_send = s.peer_qp = 0;
        s.eager =
            context_.nativeNotifyEnabled() && !globalConfig().rdma_notify_lazy;
    }
    if (notify_.eager) {
        uint32_t qp_num;
        int ret = openNotification(qp_num);
        if (ret) {
            LOG(ERROR) << "Notification QP initialization failed: " << ret;
        }
    }
    ready_wait_start_ts_.store(0, std::memory_order_relaxed);
    status_.store(UNCONNECTED, std::memory_order_relaxed);
    return 0;
}

int RdmaEndPoint::reconstruct() {
    // Invalidate any handshake that captured the previous QP set, even when
    // reconstruction fails before fresh QPs can be created.
    ++qp_generation_;

    // Save original construction parameters
    size_t num_qp = qp_list_.size();
    auto max_wr_depth = max_wr_depth_;
    auto max_sge_per_wr = max_sge_per_wr_;
    auto max_inline_bytes = max_inline_bytes_;

    // Deconstruct and reconstruct to get fresh QPs (same as delete+create)
    // Use deconstructLocked because callers already hold lock_
    int ret = deconstructLocked();
    if (ret) {
        LOG(ERROR) << "Failed to deconstruct endpoint: " << ret;
        return ret;
    }

    if (!cq_) {
        LOG(ERROR) << "No CQ available for endpoint reconstruction";
        return ERR_ENDPOINT;
    }

    // Reconstruct with same parameters as original construction
    status_.store(INITIALIZING, std::memory_order_relaxed);
    ready_wait_start_ts_.store(0, std::memory_order_relaxed);
    active_.store(true, std::memory_order_release);

    return construct(cq_, num_qp, max_sge_per_wr, max_wr_depth,
                     max_inline_bytes);
}

int RdmaEndPoint::deconstruct() {
    RWSpinlock::WriteGuard guard(lock_);
    return deconstructLocked();
}

int RdmaEndPoint::deconstructLocked() {
    // Also without a QP: the error stops one that is still being created.
    int ret = closeNotification();
    if (ret) return ret;
    peer_notify_qp_num_ = 0;
    // Adjust cq_outstanding_ before destroying QPs, so the counter is
    // always corrected even if ibv_destroy_qp fails and we return early.
    // Every posted WR is charged to the CQ: flush generates a CQE even for
    // unsignaled WRs, so remaining wr_depth is the residual CQ charge.
    bool displayed = false;
    posted_fifo_.clear();
    if (wr_depth_list_) {
        for (size_t i = 0; i < qp_list_.size(); ++i) {
            int wr_depth = wr_depth_list_[i].load(std::memory_order_relaxed);
            if (wr_depth != 0) {
                if (!displayed) {
                    LOG(WARNING)
                        << "Outstanding work requests found, CQ will not "
                           "be generated";
                    displayed = true;
                }
                if (cq_outstanding_)
                    cq_outstanding_->fetch_sub(wr_depth,
                                               std::memory_order_acq_rel);
                wr_depth_list_[i].store(0, std::memory_order_relaxed);
            }
        }
    }

    int result = 0;
    for (size_t i = 0; i < qp_list_.size(); ++i) {
        if (!qp_list_[i]) continue;  // already destroyed in a previous call
        int ret = ibv_destroy_qp(qp_list_[i]);
        if (ret) {
            LOG(ERROR) << "Failed to destroy QP[" << i
                       << "]: " << strerror(ret);
            result = ERR_ENDPOINT;
        } else {
            qp_list_[i] = nullptr;
        }
    }

    if (result) return result;

    qp_list_.clear();
    peer_qp_num_list_.clear();
    connected_auto_gid_.reset();
    delete[] wr_depth_list_;
    wr_depth_list_ = nullptr;
    return 0;
}

int RdmaEndPoint::destroyQP() { return deconstruct(); }

void RdmaEndPoint::beginDestroy() {
    RWSpinlock::WriteGuard guard(lock_);
    beginDestroyLocked();
}

void RdmaEndPoint::beginDestroyLocked() {
    auto current_status = status_.load(std::memory_order_relaxed);
    if (current_status == DESTROYING || current_status == DESTROYED) return;

    inactive_time_.store(getCurrentTimeInNano(), std::memory_order_relaxed);
    active_.store(false, std::memory_order_release);
    status_.store(DESTROYING, std::memory_order_release);
    // Also without a QP: the error stops one that is still being created.
    stopNotification();
    ready_wait_start_ts_.store(0, std::memory_order_relaxed);

    // Only endpoints that reached CONNECTED can have user WRs to flush. For
    // pre-connected endpoints, skip RESET/INIT -> ERR because there are no WRs
    // and some providers reject that state transition.
    if (!has_connected_) return;

    // Transition connected QPs to ERR state so hardware flushes inflight WRs to
    // CQ. This allows performPollCq to drain them naturally.
    for (size_t i = 0; i < qp_list_.size(); ++i) {
        if (!qp_list_[i]) continue;

        ibv_qp_attr attr;
        memset(&attr, 0, sizeof(attr));
        attr.qp_state = IBV_QPS_ERR;
        int ret = ibv_modify_qp(qp_list_[i], &attr, IBV_QP_STATE);
        if (ret) {
            LOG(WARNING) << "Failed to modify QP[" << i
                         << "] to ERR during beginDestroy: " << strerror(ret);
        }
    }
}

bool RdmaEndPoint::finishDestroy() {
    RWSpinlock::WriteGuard guard(lock_);
    auto current_status = status_.load(std::memory_order_relaxed);

    // Gate 1: already done.
    if (current_status == DESTROYED) return true;

    // Gate 2: non-two-phase path (status != DESTROYING). The endpoint
    // reached waiting_list_ without going through beginDestroy(). This is
    // the contract expected by EndpointStore::testOnlyInsertWaiting() and
    // serves as a safety net for any future non-two-phase path. Mirror the
    // pre-two-phase predicate (!hasOutstandingSlice == !active_): only
    // inactive endpoints are eligible for reclaim; active ones must stay.
    if (current_status != DESTROYING) {
        if (active_.load(std::memory_order_acquire)) return false;
        // Endpoints that never reached construct() own no RDMA resources
        // and have wr_depth_list_ uninitialized; deconstructLocked() would
        // delete[] a wild pointer. Drop them directly.
        if (qp_list_.empty()) {
            status_.store(DESTROYED, std::memory_order_relaxed);
            return true;
        }
        LOG(WARNING) << "finishDestroy called in unexpected state: "
                     << current_status
                     << ", forcing destruction to avoid waiting_list_ leak";
        // Fall through to the unified destroy path.
    } else {
        // Gate 3: two-phase path. Wait for inflight WRs to drain via CQ
        // polling. If they never drain, keep the retired endpoint alive in
        // the waiting list. Leaking this object is safer than forcing QP
        // destruction while stale slice references may still exist.
        bool has_outstanding = false;
        for (size_t i = 0; i < qp_list_.size(); ++i) {
            if (wr_depth_list_[i].load(std::memory_order_relaxed) != 0) {
                has_outstanding = true;
                break;
            }
        }
        if (has_outstanding) {
            double elapsed = (getCurrentTimeInNano() -
                              inactive_time_.load(std::memory_order_relaxed)) /
                             1e9;
            if (elapsed < kFinishDestroyTimeoutSec) return false;
            if (!finish_destroy_timeout_logged_) {
                LOG(ERROR) << "finishDestroy timed out after " << elapsed
                           << "s with outstanding WRs; keeping retired "
                              "endpoint alive to avoid UAF";
                finish_destroy_timeout_logged_ = true;
            }
            return false;
        }
    }

    // Unified destroy: tear down QPs (deconstructLocked handles
    // cq_outstanding_ adjustment internally) and bound retries to avoid
    // log flooding when ibv_destroy_qp fails permanently.
    int ret = deconstructLocked();
    if (ret) {
        finish_destroy_retries_++;
        LOG(ERROR) << "Failed to finish destroying endpoint (attempt "
                   << finish_destroy_retries_ << "/" << kFinishDestroyMaxRetries
                   << "): " << ret;
        if (finish_destroy_retries_ < kFinishDestroyMaxRetries) return false;
        LOG(ERROR) << "Giving up after " << finish_destroy_retries_
                   << " retries (possible resource leak)";
    }
    status_.store(DESTROYED, std::memory_order_relaxed);
    return true;
}

void RdmaEndPoint::setPeerNicPath(const std::string &peer_nic_path) {
    RWSpinlock::WriteGuard guard(lock_);
    auto curr_status = status_.load(std::memory_order_relaxed);
    if (curr_status != INITIALIZING && curr_status != UNCONNECTED) {
        LOG(ERROR) << "Cannot change peer NIC path after endpoint lifecycle "
                      "has started: "
                   << toString();
        return;
    }
    peer_nic_path_ = peer_nic_path;
#ifdef WITH_METRICS
    if (auto *registry = RailMetricsRegistry::instanceIfEnabled()) {
        rail_counters_.store(
            registry->getOrAdd(context_.deviceName(), peer_nic_path_),
            std::memory_order_relaxed);
    }
#endif
}

std::string RdmaEndPoint::peerNicPath() const {
    RWSpinlock::ReadGuard guard(lock_);
    return peer_nic_path_;
}

Transport::Slice::RdmaCompletionToken RdmaEndPoint::autoGidCompletionToken()
    const {
    RWSpinlock::ReadGuard guard(lock_);
    return autoGidCompletionTokenLocked();
}

Transport::Slice::RdmaCompletionToken
RdmaEndPoint::autoGidCompletionTokenLocked() const {
    if (!connected_auto_gid_ || !connected_auto_gid_->recovery_enabled) {
        return {0, 0, false, false};
    }
    return {endpoint_id_, connected_auto_gid_->selection_epoch, true,
            connected_auto_gid_->observe_success};
}

void RdmaEndPoint::rememberConnectedAutoGid(
    const PeerAutoGidSelection &local_selection,
    const HandShakeDesc &peer_desc) {
    if (!local_selection.recovery_enabled) {
        connected_auto_gid_.reset();
        return;
    }
    connected_auto_gid_ = local_selection;
    context_.rememberPeerAdvertisedGid(peer_nic_path_, peer_desc.local_gid);
}

namespace {
bool isLocalNotificationFault(ibv_wc_status status) {
    return status == IBV_WC_LOC_LEN_ERR || status == IBV_WC_LOC_QP_OP_ERR ||
           status == IBV_WC_LOC_PROT_ERR || status == IBV_WC_LOC_ACCESS_ERR ||
           status == IBV_WC_MW_BIND_ERR;
}
}  // namespace

bool RdmaEndPoint::notificationFits(const TransferMetadata::NotifyDesc &msg) {
    return msg.name.size() <= kNotifySlotBytes - kNotifyHeaderBytes &&
           msg.notify_msg.size() <=
               kNotifySlotBytes - kNotifyHeaderBytes - msg.name.size();
}
size_t RdmaEndPoint::encodeNotification(
    char *slot, const TransferMetadata::NotifyDesc &msg) {
    if (!notificationFits(msg)) return 0;
    uint32_t name_size = msg.name.size(), msg_size = msg.notify_msg.size();
    std::memcpy(slot, &name_size, 4);
    std::memcpy(slot + 4, msg.name.data(), name_size);
    std::memcpy(slot + 4 + name_size, &msg_size, 4);
    std::memcpy(slot + kNotifyHeaderBytes + name_size, msg.notify_msg.data(),
                msg_size);
    return kNotifyHeaderBytes + name_size + msg_size;
}
bool RdmaEndPoint::decodeNotification(const char *slot, size_t bytes,
                                      TransferMetadata::NotifyDesc &msg) {
    if (bytes < kNotifyHeaderBytes || bytes > kNotifySlotBytes) return false;
    uint32_t name_size = 0, msg_size = 0;
    std::memcpy(&name_size, slot, 4);
    if (name_size > bytes - kNotifyHeaderBytes) return false;
    std::memcpy(&msg_size, slot + 4 + name_size, 4);
    if (msg_size != bytes - kNotifyHeaderBytes - name_size) return false;
    msg.name.assign(slot + 4, name_size);
    msg.notify_msg.assign(slot + kNotifyHeaderBytes + name_size, msg_size);
    return true;
}

int RdmaEndPoint::postNotificationReceive(size_t slot) {
    auto &res = *notify_.res;
    ibv_sge sge{};
    sge.addr = reinterpret_cast<uint64_t>(res.recv_buffer.get() +
                                          slot * kNotifySlotBytes);
    sge.length = kNotifySlotBytes;
    sge.lkey = res.recv_mr->lkey;
    ibv_recv_wr wr{}, *bad = nullptr;
    wr.wr_id = slot;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    return ibv_post_recv(res.qp, &wr, &bad) ? ERR_ENDPOINT : 0;
}
int RdmaEndPoint::NotifyResources::release() {
    // The QP goes first: its posted receives point into recv_buffer.
    if (qp && ibv_destroy_qp(qp)) return ERR_ENDPOINT;
    qp = nullptr;
    if (send_mr && ibv_dereg_mr(send_mr)) return ERR_MEMORY;
    send_mr = nullptr;
    if (recv_mr && ibv_dereg_mr(recv_mr)) return ERR_MEMORY;
    recv_mr = nullptr;
    send_buffer.reset();
    recv_buffer.reset();
    return 0;
}
RdmaEndPoint::NotifyResources::~NotifyResources() {
    if (!release()) return;
    LOG(ERROR) << "Retaining notification buffers after teardown failure";
    (void)send_buffer.release();
    (void)recv_buffer.release();
}
int RdmaEndPoint::createNotification(NotifyResources &res) const {
    if (!context_.notify_cq_) return ERR_CONTEXT;
    ibv_qp_init_attr init{};
    init.send_cq = init.recv_cq = context_.notify_cq_;
    init.qp_type = IBV_QPT_RC;
    init.cap.max_send_wr = init.cap.max_recv_wr = kNotifySlots;
    init.cap.max_send_sge = init.cap.max_recv_sge = 1;
    init.cap.max_inline_data = globalConfig().max_inline;
    res.qp = ibv_create_qp(context_.pd(), &init);
    if (!res.qp) return ERR_ENDPOINT;
    res.inline_bytes = init.cap.max_inline_data;
    ibv_qp_attr attr{};
    attr.qp_state = IBV_QPS_INIT;
    attr.port_num = context_.portNum();
    attr.pkey_index = globalConfig().pkey_index;
    attr.qp_access_flags = IBV_ACCESS_LOCAL_WRITE;
    if (ibv_modify_qp(res.qp, &attr,
                      IBV_QP_STATE | IBV_QP_PORT | IBV_QP_PKEY_INDEX |
                          IBV_QP_ACCESS_FLAGS))
        return ERR_ENDPOINT;
    constexpr size_t bytes = kNotifySlots * kNotifySlotBytes;
    res.send_buffer = std::make_unique<char[]>(bytes);
    res.recv_buffer = std::make_unique<char[]>(bytes);
    res.send_mr = ibv_reg_mr(context_.pd(), res.send_buffer.get(), bytes,
                             IBV_ACCESS_LOCAL_WRITE);
    res.recv_mr = ibv_reg_mr(context_.pd(), res.recv_buffer.get(), bytes,
                             IBV_ACCESS_LOCAL_WRITE);
    return res.send_mr && res.recv_mr ? 0 : ERR_MEMORY;
}
// Installs a notification QP unless one is installed, and returns its number.
// The first sender and the peer's request may both find none: create_mutex
// lets one of them build it, with neither lock_ nor notify_.mutex held. An
// endpoint teardown meanwhile leaves the error that stops the install. A
// failure here is sticky, like a failed post.
int RdmaEndPoint::openNotification(uint32_t &qp_num) {
    auto &s = notify_;
    std::lock_guard<std::mutex> creating(s.create_mutex);
    {
        std::lock_guard<std::mutex> guard(s.mutex);
        if (s.error) return s.error;
        if (s.res) {
            qp_num = s.res->qp->qp_num;
            return 0;
        }
    }
    // Released after `guard` below unless installed.
    auto res = std::make_shared<NotifyResources>();
    int rc = createNotification(*res);
    std::lock_guard<std::mutex> guard(s.mutex);
    if (s.error) return s.error;
    if (rc) return s.fail(rc);
    s.res = std::move(res);
    for (size_t slot = 0; slot < kNotifySlots; ++slot)
        if (postNotificationReceive(slot)) return s.fail(ERR_ENDPOINT);
    qp_num = s.res->qp->qp_num;
    context_.registerNotifyQp(qp_num, weak_from_this());
    return 0;
}
uint32_t RdmaEndPoint::notificationQpNum() const {
    std::lock_guard<std::mutex> guard(notify_.mutex);
    return notify_.qp() && !notify_.error ? notify_.qp()->qp_num : 0;
}
// Moves the QP to RTR and RTS without notify_.mutex: beginDestroy() takes that
// mutex under lock_ and the endpoint store's lock, and does not block.
// `connecting` keeps every other thread off the QP meanwhile, and this thread
// holds it: if the endpoint is stopped before the device returns, the QP is
// released here.
int RdmaEndPoint::connectNotification(const NotifyPath &path, uint32_t peer_qp,
                                      bool peer_ready) {
    std::shared_ptr<NotifyResources> res;  // Released after `lock` below.
    auto &s = notify_;
    std::unique_lock<std::mutex> lock(s.mutex);
    // The first sender and the peer's request may both get here.
    s.cv.wait(lock, [&s] { return s.error || !s.connecting; });
    if (s.error) return s.error;
    if (s.connected) {
        if (s.peer_qp != peer_qp) return s.fail(ERR_ENDPOINT, true);
        s.send_ready = s.send_ready || peer_ready;
        return 0;
    }
    if (!peer_qp) return s.fail(ERR_NOT_IMPLEMENTED);
    res = s.res;
    s.connecting = true;
    lock.unlock();
    auto &cfg = globalConfig();
    ibv_qp_attr attr{};
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = std::min(context_.activeMTU(), cfg.mtu_length);
    attr.dest_qp_num = peer_qp;
    attr.rq_psn = 0;
    attr.max_dest_rd_atomic = 1;
    attr.min_rnr_timer = 12;
    attr.ah_attr.is_global = 1;
    attr.ah_attr.grh.dgid = path.gid;
    attr.ah_attr.grh.sgid_index = path.gid_index;
    attr.ah_attr.grh.hop_limit = 255;
    attr.ah_attr.grh.traffic_class =
        cfg.ib_traffic_class >= 0 ? cfg.ib_traffic_class : 0;
#ifdef USE_SHCA
    attr.ah_attr.dlid = u32_to_17(path.lid);
#else
    attr.ah_attr.dlid = static_cast<uint16_t>(path.lid);
#endif
    attr.ah_attr.sl = cfg.ib_service_level >= 0 ? cfg.ib_service_level : 0;
    attr.ah_attr.port_num = context_.portNum();
    int rc = ibv_modify_qp(res->qp, &attr,
                           IBV_QP_STATE | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
                               IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC |
                               IBV_QP_MIN_RNR_TIMER | IBV_QP_AV);
    if (!rc) {
        attr = {};
        attr.qp_state = IBV_QPS_RTS;
        attr.sq_psn = 0;
        attr.timeout = static_cast<uint8_t>(cfg.ib_timeout);
        attr.retry_cnt = 3;
        attr.rnr_retry =
            7;  // Like TENT, receiver backpressure is not a link fault.
        attr.max_rd_atomic = 1;
        rc = ibv_modify_qp(res->qp, &attr,
                           IBV_QP_STATE | IBV_QP_SQ_PSN | IBV_QP_TIMEOUT |
                               IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY |
                               IBV_QP_MAX_QP_RD_ATOMIC);
    }
    lock.lock();
    s.connecting = false;
    s.cv.notify_all();
    if (s.error) {
        if (s.qp()) context_.unregisterNotifyQp(s.qp()->qp_num);
        s.res.reset();
        return s.error;
    }
    if (rc) return s.fail(ERR_ENDPOINT);
    s.peer_qp = peer_qp;
    s.send_ready = peer_ready;
    s.connected = true;
    return 0;
}
// A request for a notification QP names both sides' data QPs. A peer that
// predates on-demand setup reads it as a ready ACK, which never sets up or
// replaces a data connection, and answers without a notification QP.
void RdmaEndPoint::fillNotificationRequest(HandShakeDesc &desc) const {
    desc.local_nic_path = context_.nicPath();
    desc.peer_nic_path = peer_nic_path_;
    desc.qp_num = qpNum();
    desc.peer_qp_num = peer_qp_num_list_;
    desc.ready_ack = true;
}

// Whether the peer's request or reply names this endpoint's data connection.
bool RdmaEndPoint::matchesNotification(const HandShakeDesc &desc) const {
    return connected() && desc.peer_nic_path == context_.nicPath() &&
           desc.local_nic_path == peer_nic_path_ &&
           desc.qp_num == peer_qp_num_list_ && desc.peer_qp_num == qpNum();
}

int RdmaEndPoint::acceptNotification(const HandShakeDesc &request,
                                     HandShakeDesc &reply) {
    if (!context_.nativeNotifyEnabled() || !globalConfig().rdma_notify_lazy ||
        !request.notify_qp_num) {
        reply.reply_msg = "On-demand notification QP unavailable";
        return ERR_NOT_IMPLEMENTED;
    }
    HandShakeDesc accepted;
    NotifyPath path;
    {
        RWSpinlock::ReadGuard guard(lock_);
        if (!matchesNotification(request)) {
            reply.notify_stale_endpoint = true;
            reply.reply_msg = "No such data connection for a notification QP";
            return ERR_REJECT_HANDSHAKE;
        }
        fillNotificationRequest(accepted);
        path = notify_path_;
    }
    int rc = openNotification(accepted.notify_qp_num);
    // This side can receive now, but the requester connects only after it
    // reads the reply, so nothing is sent yet (peer_ready = false).
    if (!rc) rc = connectNotification(path, request.notify_qp_num, false);
    // Retirement stores its status before it stops this QP, so the connect can
    // succeed on an endpoint that is already retired.
    if (!rc && retired()) rc = ERR_ENDPOINT;
    if (rc) {
        reply.notify_stale_endpoint = retired();
        reply.reply_msg = "Notification QP setup failed: " + std::to_string(rc);
        return rc;
    }
    reply = accepted;
    return 0;
}

// The peer answered without an on-demand QP for this endpoint: it predates
// them, has them off or could not create one. Leaves ERR_NOT_IMPLEMENTED, so
// this endpoint's notifications use TCP, and releases the local QP and its
// registrations. `stale`: the peer no longer has the data connection, so
// sendNativeNotify() also deletes the endpoint.
int RdmaEndPoint::abandonNotification(bool stale) {
    // Released after `guard` below, or by a thread that is connecting it.
    std::shared_ptr<NotifyResources> res;
    auto &s = notify_;
    std::lock_guard<std::mutex> guard(s.mutex);
    if (s.qp()) context_.unregisterNotifyQp(s.qp()->qp_num);
    res = std::move(s.res);
    return s.fail(ERR_NOT_IMPLEMENTED, stale);
}

// First notification on this endpoint: create the QP and ask the peer for its
// own. No endpoint, lifecycle or notification lock is held across the RPC.
// Nothing is sent on the QP before both exist, so the caller may deliver the
// message over TCP whenever this returns ERR_NOT_IMPLEMENTED. A failure to
// create the local QP or register its buffers returns its own error.
int RdmaEndPoint::ensureNotification() {
    HandShakeDesc request, reply;
    NotifyPath path;
    {
        RWSpinlock::ReadGuard guard(lock_);
        if (!readyToSend()) return ERR_ENDPOINT;
        fillNotificationRequest(request);
        path = notify_path_;
    }
    int rc = openNotification(request.notify_qp_num);
    if (rc) return rc;
    if (request.peer_nic_path == request.local_nic_path)
        return connectNotification(path, request.notify_qp_num);
    rc = context_.engine().sendHandshake(
        getServerNameFromNicPath(request.peer_nic_path), request, reply);
    if (rc && reply.reply_msg.empty()) {
        // No answer. The QP stays, and the next notification offers it again.
        LOG(WARNING) << "Notification QP request to " << request.peer_nic_path
                     << " failed: " << rc;
        return ERR_NOT_IMPLEMENTED;
    }
    bool stale = reply.notify_stale_endpoint;
    if (reply.reply_msg.empty() && reply.notify_qp_num) {
        RWSpinlock::ReadGuard guard(lock_);
        stale = !matchesNotification(reply);
    }
    if (stale || !reply.reply_msg.empty() || !reply.notify_qp_num)
        return abandonNotification(stale);
    return connectNotification(path, reply.notify_qp_num);
}

int RdmaEndPoint::sendNotification(
    const TransferMetadata::NotifyDesc &message) {
    if (!notificationFits(message)) return ERR_NOT_IMPLEMENTED;
    auto started = getCurrentTimeInNano();
    while (connected() && !readyToSend()) {
        if (static_cast<uint64_t>(getCurrentTimeInNano() - started) >
            kWaitExistingHandshakeTimeoutNano)
            return ERR_ENDPOINT;
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
    auto &s = notify_;
    // Not under lock_: every data submission takes lock_, and this may wait
    // for s.mutex. Retirement stores its status before stopNotification()
    // takes s.mutex, so a sender that reads CONNECTED here posts before the QP
    // is stopped or finds s.error after a wait.
    std::unique_lock<std::mutex> lock(s.mutex);
    if (!readyToSend()) return ERR_ENDPOINT;
    if (s.error) return s.error;
    if (!s.send_ready) {
        if (s.eager) return ERR_NOT_IMPLEMENTED;
        // One sender sets up the QP; the others wait for it.
        if (s.opening) {
            s.cv.wait(lock, [&s] { return s.error || !s.opening; });
        } else {
            s.opening = true;
            lock.unlock();
            int ret = ensureNotification();
            lock.lock();
            s.opening = false;
            s.cv.notify_all();
            if (ret) return ret;
        }
        if (s.error) return s.error;
        if (!s.send_ready) return ERR_NOT_IMPLEMENTED;
    }
    s.cv.wait(lock, [&s] {
        return s.error || !s.connected || s.pending < kNotifySlots;
    });
    if (s.error) return s.error;
    if (!s.connected) return ERR_NOT_IMPLEMENTED;
    auto &res = *s.res;
    char *data =
        res.send_buffer.get() + (s.next_send % kNotifySlots) * kNotifySlotBytes;
    size_t bytes = encodeNotification(data, message);
    ibv_sge sge{};
    sge.addr = reinterpret_cast<uint64_t>(data);
    sge.length = bytes;
    sge.lkey = res.send_mr->lkey;
    ibv_send_wr wr{}, *bad = nullptr;
    wr.wr_id = s.next_send % kNotifySlots;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = IBV_SEND_SIGNALED;
    if (bytes <= res.inline_bytes) wr.send_flags |= IBV_SEND_INLINE;
    if (ibv_post_send(res.qp, &wr, &bad)) return s.fail(ERR_ENDPOINT);
    ++s.next_send;
    ++s.pending;
    return 0;
}
void RdmaEndPoint::handleNotificationCompletion(
    const ibv_wc &wc, std::vector<TransferMetadata::NotifyDesc> &received) {
    auto &s = notify_;
    std::lock_guard<std::mutex> guard(s.mutex);
    if (!s.qp() || wc.qp_num != s.qp()->qp_num || s.error) return;
    if (wc.status != IBV_WC_SUCCESS) {
        LOG(ERROR) << "Native RDMA notify completion: "
                   << ibv_wc_status_str(wc.status);
        s.fail(ERR_ENDPOINT, !isLocalNotificationFault(wc.status));
        return;
    }
    const size_t slot = wc.wr_id % kNotifySlots;
    if (wc.opcode == IBV_WC_SEND && s.pending) {
        --s.pending;
        s.cv.notify_all();
    } else if (wc.opcode == IBV_WC_RECV) {
        TransferMetadata::NotifyDesc message;
        if (!decodeNotification(
                s.res->recv_buffer.get() + slot * kNotifySlotBytes, wc.byte_len,
                message)) {
            s.fail(ERR_ENDPOINT);
            return;
        }
        // The peer has connected its QP: it just sent on it.
        s.send_ready = true;
        received.push_back(std::move(message));
        if (postNotificationReceive(slot)) s.fail(ERR_ENDPOINT);
    } else {
        s.fail(ERR_ENDPOINT);
    }
}
void RdmaEndPoint::stopNotification() {
    std::lock_guard<std::mutex> guard(notify_.mutex);
    notify_.fail(ERR_ENDPOINT);
    // A QP that is being connected is left to connectNotification().
    if (notify_.qp() && !notify_.connecting) {
        ibv_qp_attr attr{};
        attr.qp_state = IBV_QPS_ERR;
        ibv_modify_qp(notify_.qp(), &attr, IBV_QP_STATE);
    }
}
int RdmaEndPoint::closeNotification() {
    auto &s = notify_;
    std::lock_guard<std::mutex> guard(s.mutex);
    s.fail(ERR_ENDPOINT);
    if (s.qp()) context_.unregisterNotifyQp(s.qp()->qp_num);
    if (s.connecting) {
        // connectNotification() holds the QP and releases it.
        s.res.reset();
    } else if (s.res) {
        int rc = s.res->release();
        if (rc) return rc;
        s.res.reset();
    }
    s.eager = false;
    return 0;
}
bool RdmaEndPoint::notificationNeedsReconnect() const {
    std::lock_guard<std::mutex> guard(notify_.mutex);
    return notify_.reconnect_needed;
}

void RdmaEndPoint::describeNotification(HandShakeDesc &desc) const {
    // A QP created on demand is never part of the data handshake.
    desc.notify_qp_num = notify_.eager ? notificationQpNum() : 0;
    desc.ctrl_channel = false;
}

int RdmaEndPoint::setupConnectionsByActive() {
    HandShakeDesc local_desc, peer_desc;
    std::string peer_server_name, peer_nic_name;
    uint64_t qp_generation = 0;
    bool do_rpc = false;
    int auto_gid_retry_count = 0;

    {
        RWSpinlock::WriteGuard guard(lock_);
        if (readyToSend()) {
            LOG(INFO) << "Connection has been established";
            return 0;
        }

        qp_generation = qp_generation_;

        // loopback mode
        if (context_.nicPath() == peer_nic_path_) {
            auto local_gid_selection =
                context_.preparePeerGidSelection(peer_nic_path_);
            int ret = doSetupConnection(
                local_gid_selection.selection.gid, context_.lid(), qpNum(),
                local_gid_selection.selection.gid_index, CONNECTED, nullptr,
                nullptr, notificationQpNum());
            if (ret == 0) {
                connected_auto_gid_ = local_gid_selection;
                ready_wait_start_ts_.store(0, std::memory_order_relaxed);
            }
            return ret;
        }

        // Only the first UNCONNECTED caller transitions to CONNECTING.
        auto current_status = status_.load(std::memory_order_relaxed);
        if (current_status == UNCONNECTED) {
            status_.store(CONNECTING, std::memory_order_relaxed);
            do_rpc = true;

            peer_server_name = getServerNameFromNicPath(peer_nic_path_);
            peer_nic_name = getNicNameFromNicPath(peer_nic_path_);
            if (peer_server_name.empty() || peer_nic_name.empty()) {
                LOG(ERROR) << "Parse peer nic path failed: " << peer_nic_path_;
                disconnectUnlocked();
                return ERR_INVALID_ARGUMENT;
            }
        }
    }

    if (!do_rpc) {
        LOG(INFO) << "Another thread is already performing the endpoint "
                     "handshake, waiting for it to complete";
        uint64_t start_time = getCurrentTimeInNano();
        uint32_t spin_count = 0;
        uint32_t sleep_us = kWaitExistingHandshakeInitialSleepUs;
        while (status_.load(std::memory_order_acquire) == CONNECTING) {
            if (spin_count < kWaitExistingHandshakeSpinCount) {
                PAUSE();
            } else {
                std::this_thread::sleep_for(
                    std::chrono::microseconds(sleep_us));
                uint32_t next = sleep_us * 2;
                sleep_us = next > kWaitExistingHandshakeMaxSleepUs
                               ? kWaitExistingHandshakeMaxSleepUs
                               : next;
            }
            ++spin_count;
            // Prevent infinite wait with a timeout
            if (getCurrentTimeInNano() - start_time >
                kWaitExistingHandshakeTimeoutNano) {
                // Timeout while waiting for another thread's handshake.
                // The QP state on this endpoint may have changed; therefore,
                // reset the connection so that subsequent callers can retry.
                RWSpinlock::WriteGuard write_guard(lock_);
                if (qp_generation != qp_generation_) {
                    return connected() ? 0 : ERR_ENDPOINT;
                }
                auto current_status = status_.load(std::memory_order_relaxed);
                if (isConnectedStatus(current_status)) return 0;
                if (current_status != CONNECTING) return ERR_ENDPOINT;
                resetConnection("wait existing handshake timeout");
                return ERR_ENDPOINT;
            }
        }
        RWSpinlock::ReadGuard guard(lock_);
        if (readyToSend()) return 0;
        return connected() ? 0 : ERR_ENDPOINT;
    }

    for (;;) {
        std::vector<uint32_t> local_qp_num;
        auto local_gid_selection =
            context_.preparePeerGidSelection(peer_nic_path_);
        {
            RWSpinlock::ReadGuard guard(lock_);
            if (qp_generation != qp_generation_) {
                return connected() ? 0 : ERR_ENDPOINT;
            }
            auto current_status = status_.load(std::memory_order_relaxed);
            if (current_status != CONNECTING &&
                !isConnectedStatus(current_status)) {
                return ERR_ENDPOINT;
            }
            local_qp_num = qpNum();
            fillLocalHandshakeDesc(context_, peer_nic_path_, local_qp_num,
                                   local_gid_selection, local_desc);
            describeNotification(local_desc);
        }
        peer_desc = HandShakeDesc();

        // Perform the RPC without holding the lock to avoid deadlock and allow
        // "simultaneous open" handshake handling.
        int rc = context_.engine().sendHandshake(peer_server_name, local_desc,
                                                 peer_desc);

        bool retry_with_new_gid = false;
        bool should_send_ready_ack = false;
        HandShakeDesc ready_ack_desc;
        {
            // Re-acquire lock before inspecting either the RPC result or
            // endpoint state. A waiter may have reconstructed this endpoint
            // with fresh QPs while the RPC was in flight.
            RWSpinlock::WriteGuard guard(lock_);
            if (qp_generation != qp_generation_) {
                if (connected()) {
                    LOG(INFO) << "Discarding stale active handshake reply and "
                                 "reusing "
                                 "the newer passive connection: "
                              << toString();
                    return 0;
                }
                LOG(WARNING)
                    << "Discarding stale active handshake reply after local "
                       "QP reconstruction: "
                    << toString();
                return ERR_ENDPOINT;
            }

            auto current_status = status_.load(std::memory_order_relaxed);
            if (current_status != CONNECTING &&
                !isConnectedStatus(current_status)) {
                LOG(WARNING)
                    << "Discarding active handshake reply for endpoint "
                       "in state "
                    << current_status << ": " << toString();
                return ERR_ENDPOINT;
            }

            // We should check the RPC return code before comparing
            // `peer_qp_num_list_` with `peer_desc.qp_num`, since a failed RPC
            // may result in an invalid `peer_desc.qp_num`.
            //
            // If the RPC failed but simultaneous-open passive setup has
            // already connected this endpoint with the same local QPs used by
            // this RPC, reuse that connection. Otherwise reset because
            // `peer_desc.qp_num` is invalid and we cannot safely infer the peer
            // state.
            if (rc) {
                if (connected()) {
                    auto current_qp_num = qpNum();
                    if (current_qp_num == local_desc.qp_num) {
                        LOG(WARNING)
                            << "Active handshake RPC failed, but "
                               "simultaneous-open passive setup already "
                               "connected this endpoint. Reusing existing "
                               "connection. rc="
                            << rc << ", local_desc.qp_num="
                            << qpListToString(local_desc.qp_num)
                            << ", current_qp_num="
                            << qpListToString(current_qp_num)
                            << ", endpoint=" << toString();
                        return 0;
                    }
                }

                LOG(ERROR)
                    << "Active handshake RPC failed; resetting endpoint. rc="
                    << rc << ", local_desc.qp_num="
                    << qpListToString(local_desc.qp_num)
                    << ", endpoint=" << toString();
                resetConnection("handshake RPC failure");
                return rc;
            }

            // Handle simultaneous open: if the peer initiates a connection
            // during our RPC and it is passively established in
            // setupConnectionsByPassive, send an explicit ready ACK after this
            // active RPC confirms that the peer's passive QPs are ready.
            if (connected()) {
                if ((peer_qp_num_list_ == peer_desc.qp_num &&
                     (!notify_.eager ||
                      peer_notify_qp_num_ == peer_desc.notify_qp_num))) {
                    if (peer_desc.ready_ack_supported) {
                        should_send_ready_ack = true;
                        ready_ack_desc = local_desc;
                        LOG(INFO) << "Received same peer QP numbers, sending "
                                     "RDMA ready ACK.";
                    } else {
                        ready_wait_start_ts_.store(0,
                                                   std::memory_order_relaxed);
                        status_.store(CONNECTED, std::memory_order_relaxed);
                        LOG(INFO) << "Peer does not support RDMA ready ACK, "
                                     "reusing connection.";
                        return 0;
                    }
                } else {
                    // This mismatch scenario should be rare. It may occur when
                    // a peer first sends us an Active RPC and establishes a
                    // connection, then restarts, and eventually accepts and
                    // responds to our Active RPC.
                    LOG(WARNING)
                        << "Peer QP list mismatch on connected endpoint, "
                           "re-establishing connection: "
                        << toString();

                    int ret =
                        resetConnection("re-establishing connection (active)");
                    if (ret) return ret;
                }
            }

            if (!should_send_ready_ack) {
                if (!peer_desc.reply_msg.empty()) {
                    LOG(ERROR) << "Rejected handshake request by peer "
                               << local_desc.peer_nic_path;
                    disconnectUnlocked();
                    return ERR_REJECT_HANDSHAKE;
                }

                if (peer_desc.local_nic_path != peer_nic_path_ ||
                    peer_desc.peer_nic_path != local_desc.local_nic_path) {
                    LOG(ERROR)
                        << "Invalid argument: received packet mismatch, "
                           "local.local_nic_path: "
                        << local_desc.local_nic_path
                        << ", local.peer_nic_path: " << local_desc.peer_nic_path
                        << ", peer.local_nic_path: " << peer_desc.local_nic_path
                        << ", peer.peer_nic_path: " << peer_desc.peer_nic_path;
                    disconnectUnlocked();
                    return ERR_REJECT_HANDSHAKE;
                }

                if (!peer_desc.auto_gid_reprobe_from.empty()) {
                    auto response_gid_selection =
                        context_.preparePeerGidSelection(
                            peer_nic_path_, peer_desc.auto_gid_reprobe_from);
                    if (response_gid_selection.selection_epoch !=
                        local_gid_selection.selection_epoch) {
                        int reset_ret = resetConnection(
                            "apply peer auto GID reprobe advisory");
                        if (reset_ret) return reset_ret;
                        qp_generation = qp_generation_;
                        status_.store(CONNECTING, std::memory_order_relaxed);
                        continue;
                    }
                }

                int ret = ERR_DEVICE_NOT_FOUND;
                std::string failure_message;
                SetupConnectionFailureInfo failure_info;
                auto connected_status = peer_desc.ready_ack_supported
                                            ? CONNECTED_WAIT_READY_ACK
                                            : CONNECTED;
                if (!peer_desc.local_gid.empty()) {
                    ret = doSetupConnection(
                        peer_desc.local_gid, peer_desc.local_lid,
                        peer_desc.qp_num,
                        local_gid_selection.selection.gid_index,
                        connected_status, &failure_message, &failure_info,
                        peer_desc.notify_qp_num);
                } else {
                    auto segment_desc =
                        context_.engine().meta()->getSegmentDescByName(
                            peer_server_name);
                    if (segment_desc) {
                        for (auto &nic : segment_desc->devices) {
                            if (nic.name == peer_nic_name) {
                                ret = doSetupConnection(
                                    nic.gid, nic.lid, peer_desc.qp_num,
                                    local_gid_selection.selection.gid_index,
                                    connected_status, &failure_message,
                                    &failure_info, peer_desc.notify_qp_num);
                                break;
                            }
                        }
                    }
                }

                if (ret == 0) {
                    rememberConnectedAutoGid(local_gid_selection, peer_desc);
                    if (peer_desc.ready_ack_supported) {
                        should_send_ready_ack = true;
                        ready_ack_desc = local_desc;
                    } else {
                        ready_wait_start_ts_.store(0,
                                                   std::memory_order_relaxed);
                        status_.store(CONNECTED, std::memory_order_relaxed);
                        return 0;
                    }
                } else {
                    if (shouldAttemptAutoGidHandshakeRetry(
                            context_.autoGidSelectionEnabled(),
                            auto_gid_retry_count,
                            globalConfig().auto_gid_max_retries,
                            failure_info.stage ==
                                SetupConnectionFailureStage::kRtr,
                            failure_info.sys_errno)) {
                        context_.requestPeerGidAdvance(peer_nic_path_);
                        auto next_gid_selection =
                            context_.preparePeerGidSelection(peer_nic_path_);
                        if (next_gid_selection.selection_epoch !=
                            local_gid_selection.selection_epoch) {
                            int reset_ret = resetConnection(
                                "retry after peer auto GID reprobe (active)");
                            if (reset_ret) return reset_ret;
                            qp_generation = qp_generation_;
                            status_.store(CONNECTING,
                                          std::memory_order_relaxed);
                            ++auto_gid_retry_count;
                            retry_with_new_gid = true;
                            LOG(WARNING)
                                << "Retry active handshake with updated local "
                                   "GID on "
                                << context_.deviceName() << ": "
                                << local_gid_selection.selection.gid << " -> "
                                << next_gid_selection.selection.gid
                                << " (attempt " << auto_gid_retry_count << "/"
                                << globalConfig().auto_gid_max_retries << ")";
                        }
                    }

                    if (!retry_with_new_gid) {
                        if (ret == ERR_DEVICE_NOT_FOUND) {
                            LOG(ERROR) << "Peer NIC " << peer_nic_name
                                       << " not found in " << peer_server_name;
                            disconnectUnlocked();
                        } else {
                            resetConnection("failed connection setup (active)");
                        }
                        return ret;
                    }
                }
            }
        }

        if (should_send_ready_ack) {
            int ack_ret = sendReadyAck(peer_server_name, ready_ack_desc);
            RWSpinlock::WriteGuard guard(lock_);
            if (ack_ret) {
                resetConnection("failed to send ready ACK");
                return ack_ret;
            }
            if (!connected()) {
                LOG(WARNING) << "Discarding RDMA ready ACK because endpoint "
                             << "is no longer connected: " << toString();
                ready_wait_start_ts_.store(0, std::memory_order_relaxed);
                return ERR_ENDPOINT;
            }
            ready_wait_start_ts_.store(0, std::memory_order_relaxed);
            status_.store(CONNECTED, std::memory_order_relaxed);
            return 0;
        }
    }
}

int RdmaEndPoint::setupConnectionsByPassive(const HandShakeDesc &peer_desc,
                                            HandShakeDesc &local_desc) {
    RWSpinlock::WriteGuard guard(lock_);
    if (peer_desc.ready_ack) {
        if (!connected()) {
            local_desc.reply_msg =
                "Received RDMA ready ACK for unconnected endpoint";
            LOG(ERROR) << local_desc.reply_msg << ": " << toString();
            return ERR_REJECT_HANDSHAKE;
        }

        if (peer_qp_num_list_ != peer_desc.qp_num ||
            (notify_.eager && peer_notify_qp_num_ != peer_desc.notify_qp_num)) {
            local_desc.reply_msg =
                "Received stale RDMA ready ACK with mismatched peer QP numbers";
            LOG(WARNING) << local_desc.reply_msg << ", ack_peer_qp_num="
                         << qpListToString(peer_desc.qp_num)
                         << ", current_peer_qp_num="
                         << qpListToString(peer_qp_num_list_) << ": "
                         << toString();
            return ERR_REJECT_HANDSHAKE;
        }

        ready_wait_start_ts_.store(0, std::memory_order_relaxed);
        status_.store(CONNECTED, std::memory_order_relaxed);
        LOG(INFO) << "Received RDMA ready ACK.";
        return 0;
    }

    if (peer_desc.peer_nic_path != context_.nicPath() ||
        peer_desc.local_nic_path != peer_nic_path_) {
        local_desc.reply_msg =
            "Invalid argument: peer nic path inconsistency, expect " +
            context_.nicPath() + " + " + peer_nic_path_ + ", while got " +
            peer_desc.peer_nic_path + " + " + peer_desc.local_nic_path;
        LOG(ERROR) << local_desc.reply_msg;
        return ERR_REJECT_HANDSHAKE;
    }

    auto advised_gid_selection = context_.preparePeerGidSelection(
        peer_nic_path_, peer_desc.auto_gid_reprobe_from);

    if (connected()) {
        bool reset_for_advisory = false;
        if (connected_auto_gid_ && connected_auto_gid_->selection_epoch !=
                                       advised_gid_selection.selection_epoch) {
            int ret = resetConnection("apply peer auto GID reprobe advisory");
            if (ret) return ret;
            reset_for_advisory = true;
        }
        // If already connected with the same peer QP info, return success
        else if ((peer_qp_num_list_ == peer_desc.qp_num &&
                  (!notify_.eager ||
                   peer_notify_qp_num_ == peer_desc.notify_qp_num))) {
            fillLocalHandshakeDesc(context_, peer_nic_path_, qpNum(),
                                   advised_gid_selection, local_desc);
            describeNotification(local_desc);
            if (!peer_desc.ready_ack_supported) {
                ready_wait_start_ts_.store(0, std::memory_order_relaxed);
                status_.store(CONNECTED, std::memory_order_relaxed);
                LOG(INFO) << "Peer does not support RDMA ready ACK, "
                             "reusing connection.";
            } else {
                LOG(INFO) << "Received same peer QP numbers, reusing "
                             "connection while waiting for ready ACK.";
            }
            return 0;
        }
        // Different peer (e.g., peer restarted)
        if (!reset_for_advisory) {
            LOG(WARNING) << "Re-establish connection: " << toString();
            int ret = resetConnection("re-establishing connection (passive)");
            if (ret) return ret;
        }
    }

    // At this point, the state can only be UNCONNECTED or CONNECTING.
    // Even if the state is CONNECTING, we can still safely proceed to
    // establish the connection on this same endpoint. Because we're holding
    // the lock, even if there are already Active RPCs sent to the same
    // peer nic path by setupConnectionsByActive on another thread, it will
    // be blocked after the RPC return. Once the lock is released, active
    // callers will confirm readiness before posting WRs.

    auto peer_server_name = getServerNameFromNicPath(peer_nic_path_);
    auto peer_nic_name = getNicNameFromNicPath(peer_nic_path_);
    if (peer_server_name.empty() || peer_nic_name.empty()) {
        local_desc.reply_msg = "Parse peer nic path failed: " + peer_nic_path_;
        LOG(ERROR) << local_desc.reply_msg;
        return ERR_INVALID_ARGUMENT;
    }

    status_.store(CONNECTING, std::memory_order_relaxed);

    auto attempt_setup_with_peer = [&](const std::string &peer_gid,
                                       uint32_t peer_lid) -> int {
        int auto_gid_retry_count = 0;
        for (;;) {
            auto local_gid_selection =
                context_.preparePeerGidSelection(peer_nic_path_);
            fillLocalHandshakeDesc(context_, peer_nic_path_, qpNum(),
                                   local_gid_selection, local_desc);
            describeNotification(local_desc);

            SetupConnectionFailureInfo failure_info;
            auto connected_status = peer_desc.ready_ack_supported
                                        ? CONNECTED_WAIT_READY_ACK
                                        : CONNECTED;
            int ret = doSetupConnection(peer_gid, peer_lid, peer_desc.qp_num,
                                        local_gid_selection.selection.gid_index,
                                        connected_status, &local_desc.reply_msg,
                                        &failure_info, peer_desc.notify_qp_num);
            if (ret == 0) {
                describeNotification(local_desc);
                rememberConnectedAutoGid(local_gid_selection, peer_desc);
                if (peer_desc.ready_ack_supported) {
                    ready_wait_start_ts_.store(getCurrentTimeInNano(),
                                               std::memory_order_relaxed);
                    status_.store(CONNECTED_WAIT_READY_ACK,
                                  std::memory_order_relaxed);
                } else {
                    ready_wait_start_ts_.store(0, std::memory_order_relaxed);
                    status_.store(CONNECTED, std::memory_order_relaxed);
                }
                return 0;
            }

            if (!shouldAttemptAutoGidHandshakeRetry(
                    context_.autoGidSelectionEnabled(), auto_gid_retry_count,
                    globalConfig().auto_gid_max_retries,
                    failure_info.stage == SetupConnectionFailureStage::kRtr,
                    failure_info.sys_errno)) {
                resetConnection("failed connection setup (passive)");
                return ret;
            }

            context_.requestPeerGidAdvance(peer_nic_path_);
            auto next_gid_selection =
                context_.preparePeerGidSelection(peer_nic_path_);
            if (next_gid_selection.selection_epoch ==
                local_gid_selection.selection_epoch) {
                resetConnection("failed connection setup (passive)");
                return ret;
            }

            int reset_ret =
                resetConnection("retry after peer auto GID reprobe (passive)");
            if (reset_ret) return reset_ret;
            status_.store(CONNECTING, std::memory_order_relaxed);
            ++auto_gid_retry_count;
            LOG(WARNING) << "Retry passive handshake with updated local GID on "
                         << context_.deviceName() << ": "
                         << local_gid_selection.selection.gid << " -> "
                         << next_gid_selection.selection.gid << " (attempt "
                         << auto_gid_retry_count << "/"
                         << globalConfig().auto_gid_max_retries << ")";
        }
    };

    if (!peer_desc.local_gid.empty()) {
        return attempt_setup_with_peer(peer_desc.local_gid,
                                       peer_desc.local_lid);
    } else {
        auto segment_desc =
            context_.engine().meta()->getSegmentDescByName(peer_server_name);
        if (segment_desc) {
            for (auto &nic : segment_desc->devices) {
                if (nic.name == peer_nic_name) {
                    return attempt_setup_with_peer(nic.gid, nic.lid);
                }
            }
        }
    }
    local_desc.reply_msg =
        "Peer nic not found in that server: " + peer_nic_path_;
    ready_wait_start_ts_.store(0, std::memory_order_relaxed);
    status_.store(UNCONNECTED, std::memory_order_relaxed);
    LOG(ERROR) << local_desc.reply_msg;
    return ERR_DEVICE_NOT_FOUND;
}

void RdmaEndPoint::disconnect() {
    RWSpinlock::WriteGuard guard(lock_);
    disconnectUnlocked();
}

int RdmaEndPoint::disconnectUnlocked() {
    auto curr_status = status_.load(std::memory_order_acquire);
    if (!isConnectedStatus(curr_status) && curr_status != CONNECTING) return 0;
    ready_wait_start_ts_.store(0, std::memory_order_relaxed);

    if (!has_connected_) {
        // This endpoint has not posted user WRs yet, but its handshake may
        // already have reached the peer. The peer can cache our QP numbers and
        // rebuild its passive endpoint around them before the active side sees
        // a setup failure. Reusing the same local QPs after RESET would make a
        // later retry ambiguous with that partially processed handshake, so
        // retry with fresh QP numbers instead.
        for (size_t i = 0; i < qp_list_.size(); ++i) {
            CHECK_EQ(wr_depth_list_[i].load(std::memory_order_relaxed), 0)
                << "Pre-connected endpoint must not have outstanding WRs";
        }
        return reconstruct();
    }

    beginDestroyLocked();
    return 0;
}

int RdmaEndPoint::resetConnection(const std::string &reason) {
    auto curr_status = status_.load(std::memory_order_acquire);
    if (curr_status != CONNECTING && !isConnectedStatus(curr_status)) return 0;
    ready_wait_start_ts_.store(0, std::memory_order_relaxed);

    if (!has_connected_) {
        int ret = disconnectUnlocked();
        if (ret) {
            LOG(ERROR) << "Failed to reset pre-connected endpoint "
                       << "(triggered by: " << reason << "): error=" << ret;
        } else {
            LOG(INFO) << "Successfully reset pre-connected endpoint "
                      << "(triggered by: " << reason << ").";
        }
        return ret;
    }

    LOG(WARNING) << "Retiring endpoint instead of resetting it (triggered by: "
                 << reason << "): " << toString();
    beginDestroyLocked();
    return ERR_ENDPOINT;
}

bool RdmaEndPoint::readyAckTimedOut() const {
    if (status() != CONNECTED_WAIT_READY_ACK) return false;
    uint64_t start_ts = ready_wait_start_ts_.load(std::memory_order_relaxed);
    return start_ts != 0 &&
           getCurrentTimeInNano() - start_ts > kReadyAckTimeoutNano;
}

int RdmaEndPoint::sendReadyAck(const std::string &peer_server_name,
                               const HandShakeDesc &local_desc) {
    HandShakeDesc ready_ack_desc = local_desc;
    ready_ack_desc.ready_ack = true;

    HandShakeDesc peer_desc;
    int rc = context_.engine().sendHandshake(peer_server_name, ready_ack_desc,
                                             peer_desc);
    if (rc) {
        LOG(ERROR) << "Failed to send RDMA ready ACK to " << peer_server_name
                   << ": " << rc;
        return rc;
    }
    if (!peer_desc.reply_msg.empty()) {
        LOG(ERROR) << "RDMA ready ACK rejected by " << peer_server_name << ": "
                   << peer_desc.reply_msg;
        return ERR_REJECT_HANDSHAKE;
    }
    return 0;
}

const std::string RdmaEndPoint::toString() const {
    auto status = status_.load(std::memory_order_relaxed);
    if (status == CONNECTED)
        return "EndPoint: local " + context_.nicPath() + ", peer " +
               peer_nic_path_;
    else if (status == CONNECTED_WAIT_READY_ACK)
        return "EndPoint: local " + context_.nicPath() + ", peer " +
               peer_nic_path_ + " (waiting ready ACK)";
    else if (status == DESTROYING)
        return "EndPoint: local " + context_.nicPath() + ", peer " +
               peer_nic_path_ + " (destroying)";
    else if (status == DESTROYED)
        return "EndPoint: local " + context_.nicPath() + " (destroyed)";
    else
        return "EndPoint: local " + context_.nicPath() + " (unconnected)";
}

size_t RdmaEndPoint::collectPostedCompletions(
    Transport::Slice *completed, std::vector<Transport::Slice *> &out) {
    RWSpinlock::WriteGuard guard(lock_);
    if (posted_fifo_.empty()) return 0;
    const int qp = completed->rdma.qp_index;
    const size_t n = collectPostedFifo(posted_fifo_[static_cast<size_t>(qp)],
                                       completed, out);
    if (n && wr_depth_list_) {
        wr_depth_list_[qp].fetch_sub(static_cast<int>(n),
                                     std::memory_order_acq_rel);
    }
    return n;
}

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
int RdmaEndPoint::submitPostSend(
    std::vector<Transport::Slice *> &slice_list,
    std::vector<Transport::Slice *> &failed_slice_list) {
    return submitPostSendLimited(slice_list, failed_slice_list,
                                 slice_list.size());
}

int RdmaEndPoint::submitPostSendLimited(
    std::vector<Transport::Slice *> &slice_list,
    std::vector<Transport::Slice *> &failed_slice_list, size_t max_count) {
#else
int RdmaEndPoint::submitPostSend(
    std::vector<Transport::Slice *> &slice_list,
    std::vector<Transport::Slice *> &failed_slice_list) {
#endif
    RWSpinlock::WriteGuard guard(lock_);
    if (!active_.load(std::memory_order_acquire) ||
        status_.load(std::memory_order_relaxed) != CONNECTED) {
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        const size_t requested = std::min(slice_list.size(), max_count);
        failed_slice_list.insert(failed_slice_list.end(), slice_list.begin(),
                                 slice_list.begin() + requested);
        slice_list.erase(slice_list.begin(), slice_list.begin() + requested);
#else
        for (auto &slice : slice_list) failed_slice_list.push_back(slice);
        slice_list.clear();
#endif
        return 0;
    }

    const size_t num_qp = qp_list_.size();
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    const size_t requested = std::min(slice_list.size(), max_count);
#else
    const size_t requested = slice_list.size();
#endif
    if (requested == 0) return 0;
    int cq_remaining = int(globalConfig().max_cqe) -
                       cq_outstanding_->load(std::memory_order_relaxed);
    if (cq_remaining <= 0) return 0;
    const auto auto_gid_token = autoGidCompletionTokenLocked();
    const int signal_interval = globalConfig().rdma_signal_interval;
    const bool use_fifo = signal_interval > 1;
    const int period = rdmaSignalPeriod(signal_interval, max_wr_depth_);

    // Charge every posted WR to CQ depth. A failed/flushed WR generates a
    // CQE even without IBV_SEND_SIGNALED, so unsignaled posts cannot exceed
    // max_cqe. The unsignaled win is fewer CQEs on the success path.
    size_t max_postable_per_qp =
        std::min({(size_t)max_wr_depth_, (size_t)cq_remaining, requested});
    std::vector<ibv_send_wr> wr_list(max_postable_per_qp, ibv_send_wr{});
    std::vector<ibv_sge> sge_list(max_postable_per_qp);
    size_t total_posted = 0;
    size_t cursor = 0;

    for (size_t qp_index = 0;
         qp_index < num_qp && cq_remaining > 0 && cursor < requested;
         ++qp_index) {
        int qp_avail = max_wr_depth_ -
                       wr_depth_list_[qp_index].load(std::memory_order_relaxed);
        if (qp_avail <= 0) continue;

        size_t remaining_qps = num_qp - qp_index;
        size_t remaining_slices = requested - cursor;
        size_t chunk = (remaining_slices + remaining_qps - 1) / remaining_qps;
        size_t start = cursor;
        size_t end = std::min(start + chunk, requested);
        int assigned_count = (int)(end - start);

        int wr_count = std::min(assigned_count, qp_avail);
        wr_count = std::min(wr_count, cq_remaining);
        if (wr_count <= 0) continue;

        // A cancellation can arrive between QPs. Leave the entire chain
        // untouched so the worker can fail just its cancelled entries after
        // releasing the endpoint locks.
        auto first = slice_list.begin() + start;
        if (Transport::BatchDesc::cancelled_batches.load(
                std::memory_order_relaxed) &&
            std::any_of(first, first + wr_count, Transport::isSliceCancelled))
            break;

        // All WRs of this chain go out in one ibv_post_send below, so stamp
        // them with one clock read rather than one per WR under lock_.
        const int64_t post_ts = getCurrentTimeInNano();
        for (int i = 0; i < wr_count; ++i) {
            auto *slice = slice_list[start + i];
            slice->rdma.endpoint = this;
            slice->rdma.auto_gid_token = auto_gid_token;
            auto &sge = sge_list[i];
            sge.addr = (uint64_t)slice->source_addr;
            sge.length = slice->length;
            sge.lkey = slice->rdma.source_lkey;

            auto &wr = wr_list[i];
            memset(&wr, 0, sizeof(ibv_send_wr));
            wr.wr_id = (uint64_t)slice;
            wr.opcode = slice->opcode == Transport::TransferRequest::READ
                            ? IBV_WR_RDMA_READ
                            : IBV_WR_RDMA_WRITE;
            wr.num_sge = 1;
            wr.sg_list = &sge;
            const bool signaled =
                !use_fifo || shouldSignalRdmaWr(i, wr_count, period);
            wr.send_flags = signaled ? IBV_SEND_SIGNALED : 0;
            wr.next = (i + 1 == wr_count) ? nullptr : &wr_list[i + 1];
            wr.wr.rdma.remote_addr = slice->rdma.dest_addr;
            wr.wr.rdma.rkey = slice->rdma.dest_rkey;
            slice->ts = post_ts;
            slice->status = Transport::Slice::POSTED;
            slice->rdma.qp_depth = &wr_depth_list_[qp_index];
            slice->rdma.qp_index = static_cast<int>(qp_index);
        }

        ibv_send_wr *bad_wr = nullptr;
        wr_depth_list_[qp_index].fetch_add(wr_count, std::memory_order_acq_rel);
        cq_outstanding_->fetch_add(wr_count, std::memory_order_acq_rel);
        // Register before ringing the doorbell. A fast completion may otherwise
        // be polled before the diagnostic registry sees the slice.
        context_.trackPostedSlices(slice_list, start, wr_count);
        int rc = ibv_post_send(qp_list_[qp_index], wr_list.data(), &bad_wr);
        size_t posted = static_cast<size_t>(wr_count);
        if (rc) {
            LOG(ERROR) << "Failed to ibv_post_send: " << strerror(rc);
            posted = bad_wr ? static_cast<size_t>(bad_wr - wr_list.data()) : 0;
            context_.untrackPostedSlices(slice_list, start + posted,
                                         wr_count - posted);
            int failed_count = 0;
            while (bad_wr) {
                int i = bad_wr - wr_list.data();
                failed_slice_list.push_back(slice_list[start + i]);
                failed_count++;
                bad_wr = bad_wr->next;
            }
            wr_depth_list_[qp_index].fetch_sub(failed_count,
                                               std::memory_order_acq_rel);
            cq_outstanding_->fetch_sub(failed_count, std::memory_order_acq_rel);
        }
        if (use_fifo && posted > 0) {
            auto &q = posted_fifo_[qp_index];
            q.insert(
                q.end(), slice_list.begin() + static_cast<ptrdiff_t>(start),
                slice_list.begin() + static_cast<ptrdiff_t>(start + posted));
            if (rc) beginDestroyLocked();
        }
        if (rc) {
            total_posted += wr_count;
            cursor += wr_count;
            break;
        }
        total_posted += wr_count;
        cursor += wr_count;
        cq_remaining -= wr_count;
    }
    slice_list.erase(slice_list.begin(),
                     slice_list.begin() + (ptrdiff_t)total_posted);
    return 0;
}

size_t RdmaEndPoint::getQPNumber() const { return qp_list_.size(); }

std::vector<uint32_t> RdmaEndPoint::qpNum() const {
    std::vector<uint32_t> ret;
    for (int qp_index = 0; qp_index < (int)qp_list_.size(); ++qp_index)
        ret.push_back(qp_list_[qp_index]->qp_num);
    return ret;
}

static int parseGidString(const std::string &gid_str, ibv_gid &gid_out) {
    if (gid_str.empty()) {
        LOG(ERROR) << "GID string is empty";
        return ERR_INVALID_ARGUMENT;
    }

    // Prepend a colon to the GID string to simplify parsing.
    std::istringstream iss(":" + gid_str);
    for (size_t i = 0; i < sizeof(gid_out.raw); i++) {
        if (iss.get() != ':') {
            LOG(ERROR) << "Invalid GID format at byte " << i
                       << ", peer_gid=" << gid_str;
            return ERR_INVALID_ARGUMENT;
        }

        uint32_t byte = 0;
        iss >> std::hex >> byte;

        if (iss.fail() || byte > 0xFF) {
            LOG(ERROR) << "Invalid GID format at byte " << i
                       << ", peer_gid=" << gid_str;
            return ERR_INVALID_ARGUMENT;
        }

        gid_out.raw[i] = static_cast<uint8_t>(byte);
    }

    // Ensure no trailing data remains after 16 bytes
    char extra;
    if (iss.get(extra)) {
        LOG(ERROR) << "GID string has trailing data after 16 bytes"
                   << ", peer_gid=" << gid_str;
        return ERR_INVALID_ARGUMENT;
    }

    return 0;
}

int RdmaEndPoint::doSetupConnection(
    const std::string &peer_gid, uint32_t peer_lid,
    std::vector<uint32_t> peer_qp_num_list, int local_gid_index,
    Status connected_status, std::string *reply_msg,
    SetupConnectionFailureInfo *failure_info, uint32_t notify_qp_num) {
    if (qp_list_.size() != peer_qp_num_list.size()) {
        std::string message =
            "QP count mismatch in peer and local endpoints, check "
            "MC_MAX_EP_PER_CTX";
        LOG(ERROR) << "[Handshake] " << message;
        if (reply_msg) *reply_msg = message;
        if (failure_info) {
            failure_info->stage = SetupConnectionFailureStage::kPeerValidation;
            failure_info->sys_errno = 0;
        }
        return ERR_INVALID_ARGUMENT;
    }

    // Verify and parse the peer GID before proceeding.
    ibv_gid peer_gid_raw = {};
    int ret = parseGidString(peer_gid, peer_gid_raw);
    if (ret) {
        std::string message = "Invalid peer GID: " + peer_gid;
        LOG(ERROR) << "[Handshake] " << message;
        if (reply_msg) *reply_msg = message;
        if (failure_info) {
            failure_info->stage = SetupConnectionFailureStage::kPeerValidation;
            failure_info->sys_errno = 0;
        }
        return ret;
    }

    for (int qp_index = 0; qp_index < (int)qp_list_.size(); ++qp_index) {
        int ret = doSetupConnection(qp_index, peer_gid_raw, peer_lid,
                                    peer_qp_num_list[qp_index], local_gid_index,
                                    reply_msg, failure_info);
        if (ret) return ret;
    }

    notify_path_ = {peer_gid_raw, peer_lid, local_gid_index};
    if (notify_.eager) {
        int notify_ret = connectNotification(notify_path_, notify_qp_num);
        if (notify_ret && notify_ret != ERR_NOT_IMPLEMENTED)
            LOG(ERROR) << "Notification connection setup failed: "
                       << notify_ret;
    }
    peer_notify_qp_num_ = notify_qp_num;
    peer_qp_num_list_ = std::move(peer_qp_num_list);
    has_connected_ = true;
    status_.store(connected_status, std::memory_order_relaxed);
    return 0;
}

int RdmaEndPoint::doSetupConnection(int qp_index, const ibv_gid &peer_gid,
                                    uint32_t peer_lid, uint32_t peer_qp_num,
                                    int local_gid_index, std::string *reply_msg,
                                    SetupConnectionFailureInfo *failure_info) {
    if (qp_index < 0 || qp_index >= (int)qp_list_.size())
        return ERR_INVALID_ARGUMENT;
    auto &qp = qp_list_[qp_index];

    // Any state -> RESET, skipped when the QP is already in RESET. Some
    // providers (e.g. irdma on Intel E810) carry out RESET by moving the
    // hardware QP to ERROR, after which RESET -> INIT fails with EINVAL.
    ibv_qp_attr attr;
    ibv_qp_init_attr init_attr;
    memset(&attr, 0, sizeof(attr));
    int cur_state = IBV_QPS_ERR;
    int ret = ibv_query_qp(qp, &attr, IBV_QP_STATE, &init_attr);
    if (ret == 0) {
        cur_state = attr.qp_state;
    } else {
        LOG(WARNING) << "[Handshake] ibv_query_qp failed, proceeding to RESET: "
                     << strerror(ret);
    }

    if (cur_state != IBV_QPS_RESET) {
        memset(&attr, 0, sizeof(attr));
        attr.qp_state = IBV_QPS_RESET;
        ret = ibv_modify_qp(qp, &attr, IBV_QP_STATE);
        if (ret) {
            std::string message = "Failed to modify QP to RESET";
            LOG(ERROR) << "[Handshake] " << message << ": " << strerror(ret);
            if (reply_msg) *reply_msg = message + ": " + strerror(ret);
            if (failure_info) {
                failure_info->stage = SetupConnectionFailureStage::kReset;
                failure_info->sys_errno = ret;
            }
            return ERR_ENDPOINT;
        }
    }

    // RESET -> INIT
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_INIT;
    attr.port_num = context_.portNum();
    attr.pkey_index = globalConfig().pkey_index;
    attr.qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
                           IBV_ACCESS_REMOTE_WRITE;
    if (context_.supportsRdmaAtomic())
        attr.qp_access_flags |= IBV_ACCESS_REMOTE_ATOMIC;
    ret = ibv_modify_qp(
        qp, &attr,
        IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
    if (ret) {
        std::string message =
            "Failed to modify QP to INIT, check local context port num";
        LOG(ERROR) << "[Handshake] " << message << ": " << strerror(ret);
        if (reply_msg) *reply_msg = message + ": " + strerror(ret);
        if (failure_info) {
            failure_info->stage = SetupConnectionFailureStage::kInit;
            failure_info->sys_errno = ret;
        }
        return ERR_ENDPOINT;
    }

    // INIT -> RTR
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = context_.activeMTU();
    if (globalConfig().mtu_length < attr.path_mtu)
        attr.path_mtu = globalConfig().mtu_length;
    attr.ah_attr.grh.dgid = peer_gid;
    // TODO gidIndex and portNum must fetch from REMOTE
    attr.ah_attr.grh.sgid_index = local_gid_index;
    attr.ah_attr.grh.hop_limit = kMaxHopLimit;
    // Set traffic class if configured (-1 means use default)
    if (globalConfig().ib_traffic_class >= 0) {
        attr.ah_attr.grh.traffic_class =
            static_cast<uint8_t>(globalConfig().ib_traffic_class);
    }
#ifdef USE_SHCA
    attr.ah_attr.dlid = u32_to_17(peer_lid);
#else
    attr.ah_attr.dlid = static_cast<uint16_t>(peer_lid);
#endif
    // Set service level if configured (-1 means use default)
    attr.ah_attr.sl = 0;
    if (globalConfig().ib_service_level >= 0) {
        attr.ah_attr.sl = static_cast<uint8_t>(globalConfig().ib_service_level);
    }
    attr.ah_attr.src_path_bits = 0;
    attr.ah_attr.static_rate = 0;
    attr.ah_attr.is_global = 1;
    attr.ah_attr.port_num = context_.portNum();
    attr.dest_qp_num = peer_qp_num;
    attr.rq_psn = 0;
    attr.max_dest_rd_atomic = static_cast<uint8_t>(context_.maxQpRdAtom());
    attr.min_rnr_timer = 12;  // 12 in previous implementation
    ret = ibv_modify_qp(qp, &attr,
                        IBV_QP_STATE | IBV_QP_PATH_MTU | IBV_QP_MIN_RNR_TIMER |
                            IBV_QP_AV | IBV_QP_MAX_DEST_RD_ATOMIC |
                            IBV_QP_DEST_QPN | IBV_QP_RQ_PSN);
    if (ret) {
        std::string message =
            "Failed to modify QP to RTR, check mtu, gid, peer lid, peer qp num";
        LOG(ERROR) << "[Handshake] " << message
                   << ": local=" << context_.nicPath()
                   << ", peer=" << peer_nic_path_ << ", qp_index=" << qp_index
                   << ", local_qp=" << qp->qp_num << ", peer_qp=" << peer_qp_num
                   << ", local_gid=" << context_.gid()
                   << ", local_gid_index=" << local_gid_index
                   << ", peer_gid=" << gidToString(peer_gid)
                   << ", peer_lid=" << peer_lid
                   << ", path_mtu=" << attr.path_mtu
                   << ", port_num=" << static_cast<int>(context_.portNum())
                   << ": " << strerror(ret);
        if (reply_msg) *reply_msg = message + ": " + strerror(ret);
        if (failure_info) {
            failure_info->stage = SetupConnectionFailureStage::kRtr;
            failure_info->sys_errno = ret;
        }
        return ERR_ENDPOINT;
    }

    // RTR -> RTS
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTS;
    attr.timeout = static_cast<uint8_t>(globalConfig().ib_timeout);
    attr.retry_cnt = kRetryCount;
    attr.rnr_retry = 7;  // or 7,RNR error
    attr.sq_psn = 0;
    attr.max_rd_atomic = static_cast<uint8_t>(context_.maxQpInitRdAtom());
    ret = ibv_modify_qp(qp, &attr,
                        IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
                            IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
                            IBV_QP_MAX_QP_RD_ATOMIC);
    if (ret) {
        std::string message = "Failed to modify QP to RTS";
        LOG(ERROR) << "[Handshake] " << message << ": " << strerror(ret);
        if (reply_msg) *reply_msg = message + ": " + strerror(ret);
        if (failure_info) {
            failure_info->stage = SetupConnectionFailureStage::kRts;
            failure_info->sys_errno = ret;
        }
        return ERR_ENDPOINT;
    }

    // Optional: pin QP to a specific LAG port for even traffic distribution
    // across bonded physical ports. num_lag_ports is queried from hardware at
    // context construction time; this block is a no-op on non-LAG devices.
    if (globalConfig().mlx5_qp_lag_port_balance) {
#ifdef USE_MLX5DV
        uint8_t n = context_.numLagPorts();
        if (n > 1) {
            uint8_t target = (uint8_t)(qp_index % n) + 1;
            int lag_ret = mlx5dv_modify_qp_lag_port(qp, target);
            if (lag_ret) {
                LOG_FIRST_N(WARNING, 4)
                    << "[RDMA] mlx5dv_modify_qp_lag_port failed"
                    << " (qp_index=" << qp_index
                    << ", target_port=" << (int)target
                    << "): " << strerror(lag_ret);
            } else {
                uint8_t cfg = 0, active = 0;
                if (mlx5dv_query_qp_lag_port(qp, &cfg, &active) == 0) {
                    VLOG(1)
                        << "[RDMA] QP[" << qp_index << "] qpn=" << qp->qp_num
                        << " lag_port cfg=" << (int)cfg
                        << " active=" << (int)active;
                } else {
                    LOG_FIRST_N(WARNING, 4)
                        << "[RDMA] mlx5dv_query_qp_lag_port failed"
                        << " (qp_index=" << qp_index << ")";
                }
            }
        }
#else
        LOG_FIRST_N(WARNING, 1)
            << "MC_MLX5_QP_LAG_PORT_BALANCE is set but binary was not built "
               "with USE_MLX5DV; ignoring";
#endif
    }

    // Optional: override the RoCEv2 UDP source port to spread QPs across
    // different ECMP/LAG paths. Empty list = leave whatever the driver
    // picked. Failure is non-fatal so unsupported devices/firmware degrade
    // gracefully.
    const auto &sports = globalConfig().mlx5_qp_udp_sports;
    if (!sports.empty()) {
#ifdef USE_MLX5DV
        uint16_t sport = sports[qp_index % sports.size()];
        int sp_ret = mlx5dv_modify_qp_udp_sport(qp, sport);
        if (sp_ret) {
            LOG_FIRST_N(WARNING, 4)
                << "[RDMA] mlx5dv_modify_qp_udp_sport failed (qp_index="
                << qp_index << ", sport=" << sport << "): " << strerror(sp_ret);
        } else {
            VLOG(1) << "[RDMA] QP[" << qp_index << "] qpn=" << qp->qp_num
                    << " udp_sport=" << sport;
        }
#else
        LOG_FIRST_N(WARNING, 1)
            << "MC_MLX5_QP_UDP_SPORTS is set but binary was not built with "
               "USE_MLX5DV; ignoring";
#endif
    }

    return 0;
}

}  // namespace mooncake
