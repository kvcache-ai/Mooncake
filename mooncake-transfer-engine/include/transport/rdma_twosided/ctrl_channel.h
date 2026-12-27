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

#ifndef RDMA_CTRL_CHANNEL_H_
#define RDMA_CTRL_CHANNEL_H_

#include <infiniband/verbs.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "transfer_metadata.h"
#include "transport/rdma_twosided/ctrl_frame.h"

namespace mooncake {

class CtrlChannelTestPeer;
class RdmaContext;
class RdmaTwoSidedTransport;

// Per-peer RDMA control channel: one RC QP dedicated to two-sided SEND/RECV
// typed CtrlFrames. Owned by RdmaTwoSidedTransport; not part of EndpointStore.
class CtrlChannel {
    friend class CtrlChannelTestPeer;

   public:
    using NotifyDesc = TransferMetadata::NotifyDesc;
    using HandShakeDesc = TransferMetadata::HandShakeDesc;

    // `active`: this end requests the channel with connectActive(); otherwise
    // it accepts the peer's request with acceptPassive().
    CtrlChannel(RdmaTwoSidedTransport &transport, RdmaContext &context,
                std::string peer_server_name, bool active);
    ~CtrlChannel();

    CtrlChannel(const CtrlChannel &) = delete;
    CtrlChannel &operator=(const CtrlChannel &) = delete;

    // Allocate QP/CQ/buffers and move QP to INIT. Does not connect.
    int construct();

    // Active: exchange ctrl handshake and bring QP to RTS.
    int connectActive();

    // Passive: complete ctrl handshake against peer_desc; fill local_desc.
    int acceptPassive(const HandShakeDesc &peer_desc,
                      HandShakeDesc &local_desc);

    bool connected() const {
        return connected_.load(std::memory_order_acquire);
    }

    uint32_t notifyQpNum() const { return qp_ ? qp_->qp_num : 0; }
    uint16_t notifyRqDepth() const {
        return static_cast<uint16_t>(recv_count_);
    }

    bool active() const { return active_; }

    const std::string &peerServerName() const { return peer_server_name_; }
    RdmaContext &context() const { return context_; }

    // Fire-and-forget: encode and post a typed CtrlFrame SEND. Returns 0 once
    // the frame is enqueued on the QP (or an error if it cannot be enqueued).
    // Delivery is confirmed asynchronously by the SEND completion: a failed WC
    // marks the channel unconnected, and the next ensureCtrlChannel() reclaims
    // it and (if enabled) falls back to OOB notify. A 0 return therefore means
    // "queued", not "delivered".
    int sendCtrlFrame(const CtrlFrame &frame);

    // Compatibility wrapper: encode NotifyDesc as NOTIFY_COMPAT frame. Shares
    // the fire-and-forget delivery semantics of sendCtrlFrame().
    int sendNotify(const NotifyDesc &notify);

    // Poll notify CQ; dispatch inbound frames via transport callbacks.
    // Returns number of WC processed; `*dispatched`, if given, is set to the
    // number of inbound frames among them. For the ctrl worker only: it is
    // the one thread that dispatches, so frames reach the transport in CQ
    // order.
    int pollCompletions(int max_entries = 16, size_t *dispatched = nullptr);

    // Requests one completion-channel event for the next completion.
    bool armCq();

    void disconnect();

   private:
    int createResources();
    // IB teardown only. Caller must hold resource_mutex_ (or be disconnect(),
    // which acquires it). Must not acquire send_mutex_.
    void releaseIbResources();
    void destroyResources();
    int postRecv(size_t idx);
    int repostAllRecvs();
    int connectQp(const std::string &peer_gid, uint32_t peer_lid,
                  uint32_t peer_qp_num);
    void dispatchRecvPayload(const uint8_t *data, size_t byte_len);
    void handleSendComplete();
    void handleRecvComplete(const ibv_wc &wc);
    // Shared CQ drain for worker poll and send-path opportunistic poll. RECV
    // WCs go to received_; the worker poll (`dispatch`) hands all of them to
    // the transport, otherwise they wait there for the worker.
    // Returns successfully handled SEND/RECV count, or <0 on poll failure.
    int drainCompletions(int max_entries, bool log_poll_error, bool dispatch,
                         size_t *dispatched = nullptr);
    // Drain SEND WCs without blocking on send slots. RECV WCs that come with
    // them are left to the ctrl worker.
    int pollSendCompletions(int max_entries = 16);
    void fillLocalDesc(HandShakeDesc &local_desc) const;
    int postSessionOpen();

    RdmaTwoSidedTransport &transport_;
    RdmaContext &context_;
    std::string peer_server_name_;
    const bool active_;

    ibv_cq *cq_ = nullptr;
    ibv_qp *qp_ = nullptr;
    ibv_mr *send_mr_ = nullptr;
    std::vector<ibv_mr *> recv_mrs_;
    std::vector<char> send_buffer_;
    std::vector<std::vector<char>> recv_buffers_;

    size_t recv_count_ = 0;
    size_t buffer_size_ = 0;
    size_t max_pending_sends_ = 0;

    // send_mutex_ guards SQ slot accounting (pending_sends_, send_wr_id_).
    // resource_mutex_ guards qp_/cq_/MRs. Nested order, when both are held,
    // is send_mutex_ then resource_mutex_. disconnect() does not nest them:
    // it wakes send waiters, drops send_mutex_, then tears down IB resources.
    std::mutex send_mutex_;
    std::condition_variable send_cv_;
    size_t pending_sends_ = 0;
    uint64_t send_wr_id_ = 0;
    uint64_t next_frame_seq_ = 1;

    std::mutex resource_mutex_;
    // RECV WCs polled and not dispatched yet, in CQ order: they are appended
    // under the resource_mutex_ hold that polled them.
    std::vector<ibv_wc> received_;
    std::atomic<bool> connected_{false};
};

}  // namespace mooncake

#endif  // RDMA_CTRL_CHANNEL_H_
