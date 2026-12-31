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

// Notifications of rdma_twosided when both ends send. Two transports in one
// process exchange CtrlChannel handshakes directly and SENDs through fake
// verbs, linked in through --wrap, so no RDMA device is needed.

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <infiniband/verbs.h>
#include <sys/eventfd.h>

#include "config.h"
#include "error.h"
#include "transfer_metadata.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_twosided/ctrl_channel.h"
#include "transport/rdma_twosided/rdma_twosided_transport.h"

using namespace mooncake;

namespace {

struct FakeCq : ibv_cq {
    std::deque<ibv_wc> completions;
};

struct FakeQp : ibv_qp {
    struct Recv {
        uint64_t wr_id;
        void *buffer;
    };
    struct Send {
        uint32_t from;
        uint64_t wr_id;
        std::vector<char> bytes;
    };
    ibv_qp_state current = IBV_QPS_RESET;
    uint32_t dest = 0;
    std::deque<Recv> recvs;
    std::deque<Send> inbound;  // Not received yet.
};

// Connects the QPs of all transports in the process. A SEND goes to the QP
// that its own QP is connected to and waits there until that one is connected
// and has a receive buffer. If that QP does not exist, the SEND completes
// with an error, as a real one does when its retries run out.
class FakeFabric {
   public:
    FakeFabric() {
        verbs_.ops.post_send = postSend;
        verbs_.ops.post_recv = postRecv;
        verbs_.ops.poll_cq = pollCq;
    }

    ibv_cq *createCq() {
        auto *cq = new FakeCq{};
        cq->context = &verbs_;
        return cq;
    }

    ibv_qp *createQp(const ibv_qp_init_attr &attr) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto *qp = new FakeQp{};
        qp->context = &verbs_;
        qp->send_cq = attr.send_cq;
        qp->recv_cq = attr.recv_cq;
        qp->qp_num = ++last_qp_num_;
        qps_[qp->qp_num] = qp;
        return qp;
    }

    void modifyQp(ibv_qp *qp, const ibv_qp_attr &attr, int mask) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto &fake = *static_cast<FakeQp *>(qp);
        if (mask & IBV_QP_STATE) fake.current = attr.qp_state;
        if (mask & IBV_QP_DEST_QPN) {
            fake.dest = attr.dest_qp_num;
            receive(fake);
        }
    }

    ibv_qp_state state(ibv_qp *qp) {
        std::lock_guard<std::mutex> lock(mutex_);
        return static_cast<FakeQp *>(qp)->current;
    }

    void destroyQp(ibv_qp *qp) {
        std::lock_guard<std::mutex> lock(mutex_);
        std::unique_ptr<FakeQp> fake(static_cast<FakeQp *>(qp));
        qps_.erase(fake->qp_num);
        for (auto &send : fake->inbound)
            completeSend(send.from, send.wr_id, IBV_WC_RETRY_EXC_ERR);
    }

    size_t qpCount() {
        std::lock_guard<std::mutex> lock(mutex_);
        return qps_.size();
    }

   private:
    static void complete(ibv_cq *cq, uint64_t wr_id, ibv_wc_opcode opcode,
                         ibv_wc_status status, size_t byte_len = 0) {
        ibv_wc wc{};
        wc.wr_id = wr_id;
        wc.status = status;
        wc.opcode = opcode;
        wc.byte_len = static_cast<uint32_t>(byte_len);
        static_cast<FakeCq *>(cq)->completions.push_back(wc);
    }

    FakeQp *find(uint32_t qp_num) {
        auto it = qps_.find(qp_num);
        return it == qps_.end() ? nullptr : it->second;
    }

    void completeSend(uint32_t qp_num, uint64_t wr_id, ibv_wc_status status) {
        if (auto *qp = find(qp_num))
            complete(qp->send_cq, wr_id, IBV_WC_SEND, status);
    }

    void receive(FakeQp &qp) {
        while (qp.dest && !qp.inbound.empty() && !qp.recvs.empty()) {
            const auto &send = qp.inbound.front();
            if (send.from == qp.dest) {
                std::memcpy(qp.recvs.front().buffer, send.bytes.data(),
                            send.bytes.size());
                complete(qp.recv_cq, qp.recvs.front().wr_id, IBV_WC_RECV,
                         IBV_WC_SUCCESS, send.bytes.size());
                qp.recvs.pop_front();
            }
            completeSend(
                send.from, send.wr_id,
                send.from == qp.dest ? IBV_WC_SUCCESS : IBV_WC_RETRY_EXC_ERR);
            qp.inbound.pop_front();
        }
    }

    static int postSend(ibv_qp *qp, ibv_send_wr *wr, ibv_send_wr **);
    static int postRecv(ibv_qp *qp, ibv_recv_wr *wr, ibv_recv_wr **);
    static int pollCq(ibv_cq *cq, int max_entries, ibv_wc *wc);

    std::mutex mutex_;
    ibv_context verbs_{};
    uint32_t last_qp_num_ = 0;
    std::unordered_map<uint32_t, FakeQp *> qps_;
};

FakeFabric *g_fabric = nullptr;

int FakeFabric::postSend(ibv_qp *qp, ibv_send_wr *wr, ibv_send_wr **) {
    auto &self = *g_fabric;
    std::lock_guard<std::mutex> lock(self.mutex_);
    auto *to = self.find(static_cast<FakeQp *>(qp)->dest);
    if (!to) {
        self.completeSend(qp->qp_num, wr->wr_id, IBV_WC_RETRY_EXC_ERR);
        return 0;
    }
    const auto *data = reinterpret_cast<const char *>(wr->sg_list->addr);
    to->inbound.push_back(
        {qp->qp_num, wr->wr_id, {data, data + wr->sg_list->length}});
    self.receive(*to);
    return 0;
}

int FakeFabric::postRecv(ibv_qp *qp, ibv_recv_wr *wr, ibv_recv_wr **) {
    auto &self = *g_fabric;
    std::lock_guard<std::mutex> lock(self.mutex_);
    auto &fake = *static_cast<FakeQp *>(qp);
    fake.recvs.push_back(
        {wr->wr_id, reinterpret_cast<void *>(wr->sg_list->addr)});
    self.receive(fake);
    return 0;
}

int FakeFabric::pollCq(ibv_cq *cq, int max_entries, ibv_wc *wc) {
    std::lock_guard<std::mutex> lock(g_fabric->mutex_);
    auto &completions = static_cast<FakeCq *>(cq)->completions;
    int count = 0;
    for (; count < max_entries && !completions.empty(); ++count) {
        wc[count] = completions.front();
        completions.pop_front();
    }
    return count;
}

}  // namespace

extern "C" {
ibv_cq *__wrap_ibv_create_cq(ibv_context *, int, void *, ibv_comp_channel *,
                             int) {
    return g_fabric->createCq();
}
int __wrap_ibv_destroy_cq(ibv_cq *cq) {
    delete static_cast<FakeCq *>(cq);
    return 0;
}
ibv_qp *__wrap_ibv_create_qp(ibv_pd *, ibv_qp_init_attr *attr) {
    return g_fabric->createQp(*attr);
}
int __wrap_ibv_modify_qp(ibv_qp *qp, ibv_qp_attr *attr, int mask) {
    g_fabric->modifyQp(qp, *attr, mask);
    return 0;
}
int __wrap_ibv_query_qp(ibv_qp *qp, ibv_qp_attr *attr, int,
                        ibv_qp_init_attr *) {
    attr->qp_state = g_fabric->state(qp);
    return 0;
}
int __wrap_ibv_destroy_qp(ibv_qp *qp) {
    g_fabric->destroyQp(qp);
    return 0;
}
// <infiniband/verbs.h> turns ibv_reg_mr() into one of these two calls.
ibv_mr *__wrap_ibv_reg_mr(ibv_pd *, void *, size_t, int) {
    return new ibv_mr{};
}
ibv_mr *__wrap_ibv_reg_mr_iova2(ibv_pd *, void *, size_t, uint64_t,
                                unsigned int) {
    return new ibv_mr{};
}
int __wrap_ibv_dereg_mr(ibv_mr *mr) {
    delete mr;
    return 0;
}
}

namespace mooncake {

class RdmaContextTestPeer {
   public:
    static std::shared_ptr<RdmaContext> make(RdmaTransport &transport) {
        auto context = std::make_shared<RdmaContext>(transport, "mlx5_fake");
        context->active_mtu_ = IBV_MTU_1024;
        context->gid_ = {};
        return context;
    }
};

class RdmaTransportTestPeer {
   public:
    // What install() sets up, without a device.
    static void bind(RdmaTransport &transport, const std::string &name) {
        transport.setNotifyEnabled(true);
        transport.metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        transport.local_server_name_ = name;
        transport.rdma_server_name_ = name;
        transport.context_list_.push_back(RdmaContextTestPeer::make(transport));
    }
    static TransferMetadata &metadata(RdmaTransport &transport) {
        return *transport.metadata_;
    }
};

class RdmaTwoSidedTransportTestPeer {
   public:
    static void startCtrlWorker(RdmaTwoSidedTransport &transport) {
        transport.ctrl_wakeup_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        transport.startCtrlWorker();
    }
    // Whether `transport` has a channel to send to `peer` on.
    static bool connected(RdmaTwoSidedTransport &transport,
                          const std::string &peer) {
        std::lock_guard<std::mutex> lock(transport.ctrl_mutex_);
        auto it = transport.ctrl_channels_.find(peer);
        return it != transport.ctrl_channels_.end() && it->second->connected();
    }
};

}  // namespace mooncake

namespace {

using HandShakeDesc = TransferMetadata::HandShakeDesc;
using NotifyDesc = TransferMetadata::NotifyDesc;
using Messages = std::vector<std::string>;
using Peer = RdmaTwoSidedTransportTestPeer;

// Returns false if `reached` is still false after 5 s.
template <typename Predicate>
bool waitFor(Predicate reached) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!reached()) {
        if (std::chrono::steady_clock::now() > deadline) return false;
        std::this_thread::yield();
    }
    return true;
}

// Hands its connect requests to `peer` directly.
class End : public RdmaTwoSidedTransport {
   public:
    End(std::string segment_name, bool start_worker)
        : name(std::move(segment_name)) {
        RdmaTransportTestPeer::bind(*this, name);
        if (start_worker) Peer::startCtrlWorker(*this);
    }

    int sendHandshake(const std::string &, const HandShakeDesc &local_desc,
                      HandShakeDesc &peer_desc) override {
        if (auto hook = std::exchange(before_next_request, nullptr)) {
            if (int ret = hook()) return ret;
        }
        return peer->onSetupRdmaConnections(local_desc, peer_desc);
    }

    int send(const std::string &message) {
        return sendRdmaNotify(peer->name, {"test", message});
    }

    // The notifications dispatched so far.
    Messages received() {
        std::vector<NotifyDesc> notifies;
        RdmaTransportTestPeer::metadata(*this).getNotifies(notifies);
        for (auto &notify : notifies) received_.push_back(notify.notify_msg);
        return received_;
    }
    // The same once there are `count` of them, or fewer after 5 s.
    Messages receive(size_t count) {
        waitFor([&] { return received().size() >= count; });
        return received_;
    }

    const std::string name;
    End *peer = nullptr;
    // Runs once this end has published its channel and before its request
    // leaves. If it returns nonzero, the request fails with that.
    std::function<int()> before_next_request;

   private:
    Messages received_;
};

class CtrlChannelTest : public ::testing::Test {
   protected:
    void SetUp() override {
        g_fabric = &fabric_;
        startA();
        startB();
    }

    void TearDown() override {
        a_.reset();
        b_.reset();
        EXPECT_EQ(fabric_.qpCount(), 0u);
        g_fabric = nullptr;
    }

    // These also restart an end that is running.
    void startA(bool with_worker = true) {
        start(a_, b_, "ctrl-a:1", with_worker);
    }
    void startB(bool with_worker = true) {
        start(b_, a_, "ctrl-b:1", with_worker);
    }

    // Both ends notify each other and every notification arrives.
    void expectDelivery() {
        const size_t at_a = a_->received().size(), at_b = b_->received().size();
        ASSERT_EQ(a_->send("a to b"), 0);
        ASSERT_EQ(b_->send("b to a"), 0);
        ASSERT_EQ(b_->receive(at_b + 1).size(), at_b + 1);
        EXPECT_EQ(b_->received().back(), "a to b");
        ASSERT_EQ(a_->receive(at_a + 1).size(), at_a + 1);
        EXPECT_EQ(a_->received().back(), "b to a");
    }

    // The QPs left, once there are at most `limit` of them: the ctrl worker
    // can hold on to a channel for one more round.
    size_t qpCountDownTo(size_t limit) {
        waitFor([&] { return fabric_.qpCount() <= limit; });
        return fabric_.qpCount();
    }

    // b's request for a channel as a receives it when b has dropped the QP
    // of that request by then. A peer without this fix does so when a's
    // request reaches it first.
    int requestOfDroppedQp(
        const std::string &gid =
            "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00") {
        HandShakeDesc request, reply;
        request.local_nic_path = b_->name + "@mlx5_fake";
        request.local_gid = gid;
        request.notify_qp_num = 1000;
        request.ctrl_channel = true;
        return a_->onSetupRdmaConnections(request, reply);
    }

    // How many SENDs an end can have on the way.
    static size_t sendWindow() {
        return std::min(globalConfig().rdma_notify_max_pending_sends,
                        globalConfig().rdma_notify_recv_count);
    }

    FakeFabric fabric_;
    std::unique_ptr<End> a_, b_;

   private:
    static void start(std::unique_ptr<End> &end, std::unique_ptr<End> &peer,
                      const char *name, bool with_worker) {
        end = std::make_unique<End>(name, with_worker);
        end->peer = peer.get();
        if (peer) peer->peer = end.get();
    }
};

// b requests a channel while a's own request is on the way. Each end then
// sends on the channel that it accepted, so it has to go on receiving on the
// one that it requested: a's is not connected yet when b's request arrives,
// b's is. The send that a's request was for fails, for the caller's fallback.
TEST_F(CtrlChannelTest, CrossedRequests) {
    a_->before_next_request = [this] { return b_->send("first of b"); };
    EXPECT_NE(a_->send("for the fallback"), 0);
    EXPECT_EQ(a_->receive(1), Messages{"first of b"});
    expectDelivery();
}

// b's request crosses a's, and a's fails after that. a does not keep the
// channel of a request that b never answered.
TEST_F(CtrlChannelTest, CrossedRequestThatFailsIsNotKept) {
    a_->before_next_request = [this] {
        EXPECT_EQ(b_->send("first of b"), 0);
        return ERR_REJECT_HANDSHAKE;
    };
    EXPECT_NE(a_->send("first of a"), 0);
    EXPECT_EQ(a_->receive(1), Messages{"first of b"});
    EXPECT_EQ(qpCountDownTo(2), 2u);
    expectDelivery();
}

// Three times, a's request crosses one of a peer that drops its own request
// then, as a peer without the fix does. What a sends to that QP is lost and
// ends the channel, so a requests the next one. a goes on receiving on the
// channel it requested last, which b answered, and closes the earlier ones.
TEST_F(CtrlChannelTest, LaterCrossedRequestClosesEarlierChannel) {
    for (int round = 0; round < 3; ++round) {
        a_->before_next_request = [this] { return requestOfDroppedQp(); };
        EXPECT_NE(a_->send("for the fallback"), 0);
        ASSERT_EQ(a_->send("lost"), 0);
        ASSERT_TRUE(waitFor([&] { return !Peer::connected(*a_, b_->name); }));
    }
    ASSERT_EQ(b_->send("b to a"), 0);
    EXPECT_EQ(a_->receive(1), Messages{"b to a"});
    // b's channel, the one a requested last, and the one a accepted last.
    EXPECT_EQ(qpCountDownTo(3), 3u);
}

// The request that supersedes a's own has no GID, so a cannot accept it. b
// still reaches a on the channel that a requested, though a has none to send
// on.
TEST_F(CtrlChannelTest, SupersededRequestOutlivesFailedAccept) {
    a_->before_next_request = [this] {
        EXPECT_NE(requestOfDroppedQp(/*gid=*/""), 0);
        return 0;
    };
    EXPECT_NE(a_->send("for the fallback"), 0);
    ASSERT_EQ(b_->send("b to a"), 0);
    EXPECT_EQ(a_->receive(1), Messages{"b to a"});
}

// a's request is answered while b's is still on its way, so a sends on the
// channel it requested and, once b's request arrives, on the one it accepted.
// b's ctrl worker starts late and finds frames on both of its channels. Those
// on the channel that b accepted are the earlier ones, and there are more of
// them than one poll takes.
TEST_F(CtrlChannelTest, EarlierChannelIsDispatchedFirst) {
    startB(/*with_worker=*/false);
    Messages sent;
    b_->before_next_request = [&] {
        for (int i = 0; i < 20; ++i) {
            sent.push_back(std::to_string(i));
            EXPECT_EQ(a_->send(sent.back()), 0);
        }
        return 0;
    };
    EXPECT_NE(b_->send("for the fallback"), 0);
    for (const char *message : {"20", "21"}) {
        sent.push_back(message);
        ASSERT_EQ(a_->send(message), 0);
    }
    Peer::startCtrlWorker(*b_);
    EXPECT_EQ(b_->receive(sent.size()), sent);
}

// As above, but b has sent on the channel that it accepted. With the default
// queue of 64, the completions of its 63 sends lie on that channel's CQ
// between two frames of a: at 16 WCs a poll, three polls with no frame in
// them. The second frame still comes before the one on b's superseded request.
TEST_F(CtrlChannelTest, EarlierChannelIsDispatchedFirstPastSendCompletions) {
    startB(/*with_worker=*/false);
    b_->before_next_request = [this] {
        EXPECT_EQ(a_->send("0"), 0);
        // One slot stays free, so that b does not poll for one.
        for (size_t i = 1; i < sendWindow(); ++i)
            EXPECT_EQ(b_->send("b to a"), 0);
        EXPECT_EQ(a_->send("1"), 0);
        return 0;
    };
    EXPECT_NE(b_->send("for the fallback"), 0);
    ASSERT_EQ(a_->send("2"), 0);
    Peer::startCtrlWorker(*b_);
    EXPECT_EQ(b_->receive(3), (Messages{"0", "1", "2"}));
}

// A restarted peer requests its channel again. a closes the one that it
// accepted before, as it did without the fix: only a channel that a requested
// itself stays open.
TEST_F(CtrlChannelTest, RestartedPeerReplacesAcceptedChannel) {
    ASSERT_EQ(b_->send("1"), 0);
    ASSERT_EQ(a_->receive(1), Messages{"1"});
    startB();
    ASSERT_EQ(b_->send("2"), 0);
    EXPECT_EQ(a_->receive(2), (Messages{"1", "2"}));
    EXPECT_EQ(qpCountDownTo(2), 2u);
}

// a's ctrl worker does not run yet. a fills its send queue, and its next send
// polls the CQ for a free slot and finds the frames of b there too. It leaves
// them to the worker, the only thread that dispatches.
TEST_F(CtrlChannelTest, SenderLeavesReceivedFramesToWorker) {
    startA(/*with_worker=*/false);
    ASSERT_EQ(b_->send("1"), 0);
    ASSERT_EQ(b_->send("2"), 0);
    for (size_t i = 0; i <= sendWindow(); ++i) ASSERT_EQ(a_->send("data"), 0);
    ASSERT_EQ(b_->receive(sendWindow() + 1).size(), sendWindow() + 1);
    EXPECT_TRUE(a_->received().empty());
    Peer::startCtrlWorker(*a_);
    EXPECT_EQ(a_->receive(2), (Messages{"1", "2"}));
}

// A sender has already taken two receives off the CQ. The next handshake
// replaces the channel before the worker gets to dispatch them.
TEST_F(CtrlChannelTest, PolledReceivesSurviveReplacement) {
    startA(/*with_worker=*/false);
    ASSERT_EQ(b_->send("1"), 0);
    ASSERT_EQ(b_->send("2"), 0);
    for (size_t i = 0; i <= sendWindow(); ++i) ASSERT_EQ(a_->send("data"), 0);
    ASSERT_EQ(b_->receive(sendWindow() + 1).size(), sendWindow() + 1);
    startB();
    ASSERT_EQ(b_->send("3"), 0);
    Peer::startCtrlWorker(*a_);
    ASSERT_TRUE(waitFor([&] {
        const auto got = a_->received();
        return !got.empty() && got.back() == "3";
    }));
    EXPECT_EQ(a_->received(), (Messages{"1", "2", "3"}));
    EXPECT_EQ(qpCountDownTo(2), 2u);
}

// As above, but no handshake replaces the channel: b is gone, a send error
// ends the channel, and a's next send reclaims it before the worker gets to
// dispatch the two receives.
TEST_F(CtrlChannelTest, PolledReceivesSurviveReclaim) {
    startA(/*with_worker=*/false);
    ASSERT_EQ(b_->send("1"), 0);
    ASSERT_EQ(b_->send("2"), 0);
    for (size_t i = 0; i <= sendWindow(); ++i) ASSERT_EQ(a_->send("data"), 0);
    ASSERT_EQ(b_->receive(sendWindow() + 1).size(), sendWindow() + 1);
    startB();
    // What a sends now completes with an error. a sees it once a sender has
    // polled the completions of the sends above, which are ahead of it on
    // the CQ: within two send queues' worth of sends.
    for (size_t i = 0; i < 2 * sendWindow() && Peer::connected(*a_, b_->name);
         ++i)
        a_->send("lost");
    ASSERT_FALSE(Peer::connected(*a_, b_->name));
    ASSERT_EQ(a_->send("3"), 0);
    Peer::startCtrlWorker(*a_);
    EXPECT_EQ(a_->receive(2), (Messages{"1", "2"}));
    EXPECT_EQ(b_->receive(1), Messages{"3"});
}

// An end whose send queue is full polls for its own completions while the ctrl
// worker delivers what the other end sends.
TEST_F(CtrlChannelTest, NotificationsStayInOrderWhileBothEndsSend) {
    constexpr int kCount = 20000;
    expectDelivery();
    Messages sent;
    for (int i = 0; i < kCount; ++i) sent.push_back(std::to_string(i));
    auto sendAll = [&](End *end) {
        return std::async(std::launch::async, [&sent, end] {
            int failures = 0;
            for (const auto &message : sent)
                failures += end->send(message) != 0;
            return failures;
        });
    };
    auto from_a = sendAll(a_.get()), from_b = sendAll(b_.get());
    ASSERT_EQ(from_a.get(), 0);
    ASSERT_EQ(from_b.get(), 0);
    // After the one notification of expectDelivery().
    auto after = [&sent](const char *first) {
        Messages all{first};
        all.insert(all.end(), sent.begin(), sent.end());
        return all;
    };
    EXPECT_TRUE(b_->receive(kCount + 1) == after("a to b"));
    EXPECT_TRUE(a_->receive(kCount + 1) == after("b to a"));
}

}  // namespace
