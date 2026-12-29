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

#include <gtest/gtest.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "tent/common/utils/string_builder.h"
#include "tent/transport/rdma/endpoint.h"
#include "tent/transport/rdma/endpoint_store.h"
#include "tent/transport/rdma/slice.h"

namespace mooncake {
namespace tent {

class EndpointTestAccess {
   public:
    static void attachNotificationResources(RdmaEndPoint& endpoint,
                                            RdmaContext& context, ibv_qp& qp,
                                            ibv_mr& recv_mr, ibv_mr& send_mr) {
        endpoint.context_ = &context;
        endpoint.notify_qp_ = &qp;
        endpoint.notify_recv_mr_ = &recv_mr;
        endpoint.notify_send_mr_ = &send_mr;
        endpoint.notify_recv_buffer_ = std::make_unique<char[]>(128);
        endpoint.notify_send_buffer_ = std::make_unique<char[]>(128);
        endpoint.status_.store(RdmaEndPoint::EP_HANDSHAKING);
    }
    static int notificationBufferCount(const RdmaEndPoint& endpoint) {
        return (endpoint.notify_recv_buffer_ != nullptr) +
               (endpoint.notify_send_buffer_ != nullptr);
    }

    // Puts a context-less endpoint into the state a completed bootstrap
    // leaves behind, so accept() can be driven without an RDMA device.
    static void markConnected(RdmaEndPoint& endpoint,
                              const std::string& peer_server_name,
                              const std::string& peer_nic_name,
                              const std::vector<uint32_t>& peer_qp_num_list) {
        endpoint.peer_server_name_ = peer_server_name;
        endpoint.peer_nic_name_ = peer_nic_name;
        endpoint.peer_qp_num_list_ = peer_qp_num_list;
        endpoint.status_.store(RdmaEndPoint::EP_READY,
                               std::memory_order_relaxed);
    }

    static void markNotifyConnected(RdmaEndPoint& endpoint) {
        endpoint.notify_connected_.store(true, std::memory_order_relaxed);
    }

    static void beginDestroy(RdmaEndPoint& endpoint) {
        endpoint.beginDestroy();
    }

    // Stands in for notification WRs posted on the notify QP whose
    // completions the worker has not polled yet.
    static void setNotifyInflight(RdmaEndPoint& endpoint, uint32_t count) {
        endpoint.notify_inflight_.store(count, std::memory_order_release);
    }

    static void setNotifyPendingCount(RdmaEndPoint& endpoint, size_t count) {
        std::lock_guard<std::mutex> lock(endpoint.notify_send_mutex_);
        endpoint.notify_pending_count_ = count;
    }

    static std::chrono::milliseconds notifySendStallTimeout() {
        return RdmaEndPoint::kNotifySendStallTimeout;
    }

    static std::mutex& notifyResourceMutex(RdmaEndPoint& endpoint) {
        return endpoint.notify_resource_mutex_;
    }

    static bool notifyConnected(const RdmaEndPoint& endpoint) {
        return endpoint.notify_connected_.load(std::memory_order_relaxed);
    }

    static constexpr size_t notifyBufferSize() {
        return RdmaEndPoint::kNotifyBufferSize;
    }

    static constexpr size_t notifyMaxPendingSends() {
        return RdmaEndPoint::kNotifyMaxPendingSends;
    }

    static char* notifySlotPtr(char* base, size_t idx) {
        return RdmaEndPoint::notifySlotPtr(base, idx);
    }

    static bool encodeNotifyPayload(char* slot, const std::string& name,
                                    const std::string& msg, uint32_t* out_len) {
        return RdmaEndPoint::encodeNotifyPayload(slot, name, msg, out_len);
    }

    static bool decodeNotifyPayload(const char* data, size_t byte_len,
                                    std::string* name, std::string* msg) {
        return RdmaEndPoint::decodeNotifyPayload(data, byte_len, name, msg);
    }
};

class RdmaContextTestPeer {
   public:
    static IbvSymbols& verbs(RdmaContext& context) { return context.verbs_; }
    static void bindStore(RdmaContext& context,
                          std::shared_ptr<EndpointStore> store, ibv_pd& pd) {
        context.endpoint_store_ = std::move(store);
        context.native_pd_ = &pd;
    }
};

class EndpointStoreTestAccess {
   public:
    static void retain(FIFOEndpointStore& store,
                       std::shared_ptr<RdmaEndPoint> endpoint) {
        endpoint->beginDestroy();
        store.waiting_list_.insert(std::move(endpoint));
    }
};

namespace {

TEST(EndpointLifecycleTest, DefaultConstructedEndpointOwnsNoResources) {
    RdmaEndPoint endpoint;

    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_UNINIT);
    EXPECT_TRUE(endpoint.qpNum().empty());
    EXPECT_EQ(endpoint.getInflightSlices(), 0);
    EXPECT_EQ(endpoint.notifyQpNum(), 0);
}

TEST(EndpointLifecycleTest, DefaultConstructedEndpointCanBeDestroyed) {
    RdmaEndPoint endpoint;

    EXPECT_EQ(endpoint.deconstruct(), 0);
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYED);
    EXPECT_TRUE(endpoint.qpNum().empty());
}

TEST(EndpointLifecycleTest, DeconstructIsIdempotent) {
    RdmaEndPoint endpoint;

    ASSERT_EQ(endpoint.deconstruct(), 0);
    EXPECT_EQ(endpoint.deconstruct(), 0);
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYED);
}

TEST(EndpointLifecycleTest, DestroyedEndpointCannotBeConstructedAgain) {
    RdmaEndPoint endpoint;

    ASSERT_EQ(endpoint.deconstruct(), 0);
    EXPECT_NE(endpoint.construct(nullptr, nullptr, "reused"), 0);
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYED);
}

TEST(EndpointLifecycleTest, TwoPhaseDestroyHandlesUninitializedEndpoint) {
    RdmaEndPoint endpoint;

    endpoint.beginDestroy();
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_TRUE(endpoint.finishDestroy());
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYED);
}

TEST(EndpointLifecycleTest, FinishDestroyRejectsNonRetiringEndpoint) {
    RdmaEndPoint endpoint;

    EXPECT_FALSE(endpoint.finishDestroy());
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_UNINIT);
}

TEST(EndpointLifecycleTest, FinishDestroyIsIdempotent) {
    RdmaEndPoint endpoint;

    endpoint.beginDestroy();
    ASSERT_TRUE(endpoint.finishDestroy());
    EXPECT_TRUE(endpoint.finishDestroy());
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYED);
}

TEST(EndpointLifecycleTest, NotificationFailsWhenEndpointIsNotConnected) {
    RdmaEndPoint endpoint;

    EXPECT_FALSE(endpoint.sendNotification("name", "message"));
}

TEST(EndpointLifecycleTest, NotifySlotsAreAdjacentAndNonOverlapping) {
    std::vector<char> buf(EndpointTestAccess::notifyMaxPendingSends() *
                          EndpointTestAccess::notifyBufferSize());
    char* slot0 = EndpointTestAccess::notifySlotPtr(buf.data(), 0);
    char* slot1 = EndpointTestAccess::notifySlotPtr(buf.data(), 1);
    char* last = EndpointTestAccess::notifySlotPtr(
        buf.data(), EndpointTestAccess::notifyMaxPendingSends() - 1);
    EXPECT_EQ(slot0, buf.data());
    EXPECT_EQ(static_cast<size_t>(slot1 - slot0),
              EndpointTestAccess::notifyBufferSize());
    EXPECT_EQ(static_cast<size_t>(last - slot0),
              (EndpointTestAccess::notifyMaxPendingSends() - 1) *
                  EndpointTestAccess::notifyBufferSize());
    EXPECT_EQ(last + EndpointTestAccess::notifyBufferSize(),
              buf.data() + buf.size());
}

TEST(EndpointLifecycleTest, NotifyAdjacentSlotsDoNotCrosstalk) {
    // Recv used to be 256 independent vectors. After coalescing, a wrong
    // offset would mix payload from a neighbor slot.
    const size_t slot_size = EndpointTestAccess::notifyBufferSize();
    const size_t nslots = EndpointTestAccess::notifyMaxPendingSends();
    std::vector<char> buf(nslots * slot_size, '\xee');
    const size_t indices[] = {0, 1, 2, 127, 254, 255};
    uint32_t encoded[6] = {};
    for (size_t i = 0; i < 6; ++i) {
        const size_t idx = indices[i];
        std::string name = "n" + std::to_string(idx);
        std::string msg =
            "payload-" + std::to_string(idx) + std::string(2048, 'x');
        ASSERT_TRUE(EndpointTestAccess::encodeNotifyPayload(
            EndpointTestAccess::notifySlotPtr(buf.data(), idx), name, msg,
            &encoded[i]));
        ASSERT_GT(encoded[i], 8u);
        ASSERT_LE(encoded[i], slot_size);
    }
    for (size_t i = 0; i < 6; ++i) {
        const size_t idx = indices[i];
        std::string name;
        std::string msg;
        ASSERT_TRUE(EndpointTestAccess::decodeNotifyPayload(
            EndpointTestAccess::notifySlotPtr(buf.data(), idx), encoded[i],
            &name, &msg))
            << "slot " << idx;
        EXPECT_EQ(name, "n" + std::to_string(idx));
        EXPECT_EQ(msg,
                  "payload-" + std::to_string(idx) + std::string(2048, 'x'));
        // Trailing bytes in the 64KiB slot stay the fill pattern, so a
        // too-long read would have picked up 0xee as name_len.
        ASSERT_TRUE(EndpointTestAccess::decodeNotifyPayload(
            EndpointTestAccess::notifySlotPtr(buf.data(), idx), slot_size,
            &name, &msg));
        EXPECT_EQ(name, "n" + std::to_string(idx));
    }
    // Slot 3 was never written; decoding the fill pattern must fail rather
    // than returning a neighbor's payload.
    std::string name;
    std::string msg;
    EXPECT_FALSE(EndpointTestAccess::decodeNotifyPayload(
        EndpointTestAccess::notifySlotPtr(buf.data(), 3), slot_size, &name,
        &msg));
}

TEST(EndpointLifecycleTest, NotifyPayloadRejectedWhenLargerThanSlot) {
    std::vector<char> slot(EndpointTestAccess::notifyBufferSize());
    uint32_t encoded = 0;
    std::string too_big(EndpointTestAccess::notifyBufferSize(), 'z');
    EXPECT_FALSE(EndpointTestAccess::encodeNotifyPayload(slot.data(), "n",
                                                         too_big, &encoded));
}

// The notify QP must take its path and retry attributes from EndPointParams
// like the data QPs do (setupOneQP), not from hard-coded tutorial values:
// with timeout=0x12 and retry_cnt=7 a dead peer path took ~8.6 s to report
// on the notify QP while the data QPs of the same endpoint gave up in ~0.5 s,
// and no configuration could change that.
TEST(EndpointLifecycleTest, NotifyQpAttrsFollowEndpointParams) {
    EndPointParams params;
    params.path_mtu = IBV_MTU_1024;
    params.min_rnr_timer = 5;
    params.send_timeout = 20;
    params.send_retry_count = 3;
    params.send_rnr_count = 2;

    const NotifyQpRtrAttrs rtr = buildNotifyQpRtrAttrs(params);
    EXPECT_EQ(rtr.path_mtu, IBV_MTU_1024);
    EXPECT_EQ(rtr.min_rnr_timer, 5);
    // SEND/RECV only: one outstanding read/atomic, independent of the
    // data-QP setting.
    EXPECT_EQ(rtr.max_dest_rd_atomic, 1);

    const NotifyQpRtsAttrs rts = buildNotifyQpRtsAttrs(params);
    EXPECT_EQ(rts.timeout, 20);
    EXPECT_EQ(rts.retry_cnt, 3);
    // rnr_retry is pinned: RNR NAKs are flow control on the notify QP, not
    // a fault, so send_rnr_count (2 above) must not reach it.
    EXPECT_EQ(rts.rnr_retry, 7);
    EXPECT_EQ(rts.max_rd_atomic, 1);
}

// With default EndPointParams the notify QP gets the data QPs' budget:
// timeout 14 (4.096us * 2^14 ~= 67 ms per attempt), 7 retries and the
// 0.64 ms RNR timer, plus the pinned unbounded RNR retry. The notify QP
// follows these defaults now, so a change to them must show up here as a
// deliberate decision.
TEST(EndpointLifecycleTest, NotifyQpAttrsDefaultsMatchDataQp) {
    EndPointParams defaults;
    const NotifyQpRtrAttrs rtr = buildNotifyQpRtrAttrs(defaults);
    EXPECT_EQ(rtr.path_mtu, IBV_MTU_4096);
    EXPECT_EQ(rtr.min_rnr_timer, 12);
    const NotifyQpRtsAttrs rts = buildNotifyQpRtsAttrs(defaults);
    EXPECT_EQ(rts.timeout, 14);
    EXPECT_EQ(rts.retry_cnt, 7);
    EXPECT_EQ(rts.rnr_retry, 7);
}

// Full send queue: one bounded wait, then immediate failures until a
// completion re-arms the wait.
TEST(EndpointLifecycleTest, NotificationSendGivesUpWhenPeerStopsCompleting) {
    using Clock = std::chrono::steady_clock;
    using std::chrono::milliseconds;
    const auto stall = EndpointTestAccess::notifySendStallTimeout();

    RdmaEndPoint endpoint;
    EndpointTestAccess::markConnected(endpoint, "10.0.0.1:12345", "mlx5_0",
                                      {100, 101});
    EndpointTestAccess::markNotifyConnected(endpoint);
    EndpointTestAccess::setNotifyPendingCount(
        endpoint, EndpointTestAccess::notifyMaxPendingSends());

    // A send that never gives up is unblocked by a completion, so a
    // regression fails here instead of hanging; holding the resource mutex
    // shows giving up does not go on to post.
    auto send = [&](bool hold_resource) {
        std::unique_lock<std::mutex> held(
            EndpointTestAccess::notifyResourceMutex(endpoint), std::defer_lock);
        if (hold_resource) held.lock();
        const auto started = Clock::now();
        auto result = std::async(std::launch::async, [&] {
            return endpoint.sendNotification("name", "message");
        });
        const bool returned =
            result.wait_for(stall * 4) == std::future_status::ready;
        if (held.owns_lock()) held.unlock();
        if (!returned) endpoint.handleNotifySendComplete(0);
        EXPECT_TRUE(returned);
        EXPECT_FALSE(result.get());
        return std::chrono::duration_cast<milliseconds>(Clock::now() - started);
    };
    EXPECT_GE(send(true), stall - milliseconds(100));
    EXPECT_LT(send(false), stall / 2);  // stalled: no second wait

    endpoint.handleNotifySendComplete(0);  // re-arms the wait
    EndpointTestAccess::setNotifyPendingCount(
        endpoint, EndpointTestAccess::notifyMaxPendingSends());
    EXPECT_GE(send(false), stall - milliseconds(100));
}

TEST(EndpointLifecycleTest, NotifyLocalFaultKeepsEndpointServingData) {
    // A fault confined to the notify QP must not retire the endpoint: doing so
    // moves every data QP to ERR and flushes in-flight transfers.
    RdmaEndPoint endpoint;
    EndpointTestAccess::markConnected(endpoint, "10.0.0.1:12345", "mlx5_0",
                                      {100, 101});
    EndpointTestAccess::markNotifyConnected(endpoint);

    endpoint.disableNotification("notify QP local completion error");

    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_READY);
    EXPECT_FALSE(EndpointTestAccess::notifyConnected(endpoint));
    // The caller now learns notifications are gone instead of silently posting
    // to a dead QP.
    EXPECT_FALSE(endpoint.sendNotification("name", "message"));
}

TEST(EndpointLifecycleTest, DisableNotificationIsIdempotent) {
    RdmaEndPoint endpoint;
    EndpointTestAccess::markConnected(endpoint, "10.0.0.1:12345", "mlx5_0",
                                      {100, 101});
    EndpointTestAccess::markNotifyConnected(endpoint);

    endpoint.disableNotification("first");
    endpoint.disableNotification("second");

    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_READY);
    EXPECT_FALSE(EndpointTestAccess::notifyConnected(endpoint));
}

TEST(EndpointLifecycleTest, SharedFromThisUsesRealEndpointOwnership) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    std::weak_ptr<RdmaEndPoint> weak = endpoint->shared_from_this();

    auto locked = weak.lock();
    ASSERT_NE(locked, nullptr);
    EXPECT_EQ(locked.get(), endpoint.get());

    locked.reset();
    endpoint.reset();
    EXPECT_TRUE(weak.expired());
}

TEST(EndpointLifecycleTest, SliceAccessWhileEndpointAlive) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    RdmaSlice slice;
    slice.ep_weak_ptr = endpoint;

    auto locked = slice.ep_weak_ptr.lock();
    ASSERT_NE(locked, nullptr);
    EXPECT_EQ(locked.get(), endpoint.get());
}

TEST(EndpointLifecycleTest, SliceAccessAfterEndpointEvicted) {
    RdmaSlice slice;
    {
        auto endpoint = std::make_shared<RdmaEndPoint>();
        slice.ep_weak_ptr = endpoint;
        ASSERT_FALSE(slice.ep_weak_ptr.expired());
    }

    EXPECT_TRUE(slice.ep_weak_ptr.expired());
    EXPECT_EQ(slice.ep_weak_ptr.lock(), nullptr);
}

TEST(EndpointLifecycleTest, MultipleSlicesShareEndpointLifetime) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    RdmaSlice slices[3];
    for (auto& slice : slices) slice.ep_weak_ptr = endpoint;

    for (auto& slice : slices) {
        auto locked = slice.ep_weak_ptr.lock();
        ASSERT_NE(locked, nullptr);
        EXPECT_EQ(locked.get(), endpoint.get());
    }

    endpoint.reset();
    for (auto& slice : slices) {
        EXPECT_TRUE(slice.ep_weak_ptr.expired());
        EXPECT_EQ(slice.ep_weak_ptr.lock(), nullptr);
    }
}

TEST(EndpointLifecycleTest, SliceReferenceTellsEndpointsApart) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    auto other = std::make_shared<RdmaEndPoint>();
    const SliceEndpointRef none;
    const SliceEndpointRef ref(endpoint);

    EXPECT_FALSE(none.refersTo(endpoint));
    EXPECT_TRUE(ref.refersTo(endpoint));
    EXPECT_FALSE(ref.refersTo(other));

    endpoint.reset();
    EXPECT_TRUE(ref.expired());
    EXPECT_FALSE(ref.refersTo(other));
}

TEST(EndpointLifecycleTest, SliceWeakPtrResetClearsReference) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    RdmaSlice slice;
    slice.ep_weak_ptr = endpoint;

    slice.ep_weak_ptr.reset();

    EXPECT_TRUE(slice.ep_weak_ptr.expired());
    EXPECT_EQ(slice.ep_weak_ptr.lock(), nullptr);
    EXPECT_NE(endpoint, nullptr);
}

TEST(EndpointLifecycleTest, BootstrapWithNewPeerQpsRetiresEstablishedEndpoint) {
    // The peer dropped its endpoint (store eviction or a transfer failure)
    // and bootstraps again with a fresh QP set. The established endpoint now
    // points at QPs that no longer exist, so it must retire instead of
    // staying EP_READY and rejecting every later bootstrap from that peer.
    RdmaEndPoint endpoint;
    EndpointTestAccess::markConnected(endpoint, "10.0.0.1:12345", "mlx5_0",
                                      {100, 101});

    BootstrapDesc peer_desc, local_desc;
    peer_desc.local_nic_path = MakeNicPath("10.0.0.1:12345", "mlx5_0");
    peer_desc.qp_num = {200, 201};

    EXPECT_FALSE(endpoint.accept(peer_desc, local_desc).ok());
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYING);
    // The failed accept does not populate a GID. The transport retries on a
    // newly inserted endpoint in the same bootstrap RPC so the initiator is
    // not left with an empty reply.
    EXPECT_TRUE(local_desc.local_gid.empty());
}

TEST(EndpointLifecycleTest, ExternalOwnerCanReleaseAfterExplicitDeconstruct) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    std::weak_ptr<RdmaEndPoint> weak = endpoint;

    ASSERT_EQ(endpoint->deconstruct(), 0);
    EXPECT_EQ(endpoint->status(), RdmaEndPoint::EP_DESTROYED);

    endpoint.reset();
    EXPECT_TRUE(weak.expired());
}

// Destroying the notify QP takes its completions with it, so an endpoint
// whose notify CQ has not caught up is not finished yet. The data QPs have
// their own counters; this is the notify side of the same gate.
TEST(EndpointLifecycleTest, FinishDestroyWaitsForNotifyCompletions) {
    RdmaEndPoint endpoint;
    EndpointTestAccess::markConnected(endpoint, "10.0.0.1:12345", "mlx5_0",
                                      {100, 101});
    EndpointTestAccess::markNotifyConnected(endpoint);
    EndpointTestAccess::setNotifyInflight(endpoint, 3);
    EndpointTestAccess::beginDestroy(endpoint);

    EXPECT_FALSE(endpoint.finishDestroy());
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYING);
    endpoint.noteNotifyCompletion();
    endpoint.noteNotifyCompletion();
    EXPECT_FALSE(endpoint.finishDestroy());

    endpoint.noteNotifyCompletion();
    EXPECT_EQ(endpoint.notifyInflight(), 0u);
    // Never below zero, whatever order the completions arrive in.
    endpoint.noteNotifyCompletion();
    EXPECT_EQ(endpoint.notifyInflight(), 0u);

    EXPECT_TRUE(endpoint.finishDestroy());
    EXPECT_EQ(endpoint.status(), RdmaEndPoint::EP_DESTROYED);
}

// A consumed notify RECV slot is posted again only while the endpoint is
// ready and its notify QP connected. Retirement moves the QP to ERR, and so
// does the local fault that disables notifications, so neither may re-arm.
TEST(EndpointLifecycleTest, NotifyRecvIsRearmedOnlyWhileReady) {
    using S = RdmaEndPoint;
    EXPECT_TRUE(S::shouldRearmNotifyRecv(S::EP_READY, true));
    EXPECT_FALSE(S::shouldRearmNotifyRecv(S::EP_READY, false));
    EXPECT_FALSE(S::shouldRearmNotifyRecv(S::EP_DESTROYING, true));
    EXPECT_FALSE(S::shouldRearmNotifyRecv(S::EP_DESTROYED, false));
    EXPECT_FALSE(S::shouldRearmNotifyRecv(S::EP_HANDSHAKING, true));

    // The states the endpoint actually passes through.
    RdmaEndPoint endpoint;
    EndpointTestAccess::markConnected(endpoint, "10.0.0.1:12345", "mlx5_0",
                                      {100, 101});
    EndpointTestAccess::markNotifyConnected(endpoint);
    EXPECT_TRUE(S::shouldRearmNotifyRecv(endpoint.status(),
                                         endpoint.notifyConnected()));
    endpoint.disableNotification("test");
    EXPECT_EQ(endpoint.status(), S::EP_READY);
    EXPECT_FALSE(S::shouldRearmNotifyRecv(endpoint.status(),
                                          endpoint.notifyConnected()));
    EndpointTestAccess::beginDestroy(endpoint);
    EXPECT_FALSE(S::shouldRearmNotifyRecv(endpoint.status(),
                                          endpoint.notifyConnected()));
}

// Verbs failures must preserve the whole owner graph, including terminal
// destructors that have no caller left to retry cleanup. No RNIC is needed.
class RdmaTeardownTest : public ::testing::Test {
   protected:
    static inline bool fail_qp = false;
    static inline bool fail_mr = false;
    static inline size_t deregistrations = 0;
    RdmaTransport transport_;
    std::unique_ptr<RdmaContext> context_;
    std::shared_ptr<RdmaEndPoint> endpoint_;
    ibv_qp qp_{};
    ibv_mr recv_mr_{}, send_mr_{};
    ibv_pd pd_{};

    void SetUp() override {
        fail_qp = fail_mr = false;
        deregistrations = 0;
        context_ = std::make_unique<RdmaContext>(transport_);
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_destroy_qp = [](ibv_qp*) {
            if (!fail_qp) return 0;
            errno = EIO;
            return EIO;
        };
        verbs.ibv_dereg_mr = [](ibv_mr*) {
            ++deregistrations;
            if (!fail_mr) return 0;
            errno = EIO;
            return EIO;
        };
        verbs.ibv_dealloc_pd = [](ibv_pd*) { return 0; };
        endpoint_ = std::make_shared<RdmaEndPoint>();
        EndpointTestAccess::attachNotificationResources(
            *endpoint_, *context_, qp_, recv_mr_, send_mr_);
    }
    void TearDown() override {
        fail_qp = fail_mr = false;
        if (context_) {
            endpoint_.reset();
            context_.reset();
        }
    }
    void bindStore() {
        auto store = std::make_shared<FIFOEndpointStore>(*context_, 1);
        EndpointStoreTestAccess::retain(*store, endpoint_);
        RdmaContextTestPeer::bindStore(*context_, std::move(store), pd_);
    }
};

TEST_F(RdmaTeardownTest, ExplicitEndpointTeardownRetainsBuffersUntilRetry) {
    fail_qp = true;
    EXPECT_NE(endpoint_->deconstruct(), 0);
    EXPECT_EQ(deregistrations, 0u);
    EXPECT_EQ(EndpointTestAccess::notificationBufferCount(*endpoint_), 2);
    fail_qp = false;
    fail_mr = true;
    EXPECT_NE(endpoint_->deconstruct(), 0);
    EXPECT_EQ(deregistrations, 2u);
    EXPECT_EQ(EndpointTestAccess::notificationBufferCount(*endpoint_), 2);
    fail_mr = false;
    EXPECT_EQ(endpoint_->deconstruct(), 0);
    EXPECT_EQ(deregistrations, 4u);
    EXPECT_EQ(EndpointTestAccess::notificationBufferCount(*endpoint_), 0);
}

TEST_F(RdmaTeardownTest, ExplicitContextDisableCanBeRetried) {
    bindStore();
    fail_qp = true;
    EXPECT_NE(context_->disable(), 0);
    EXPECT_EQ(EndpointTestAccess::notificationBufferCount(*endpoint_), 2);
    fail_qp = false;
    EXPECT_EQ(context_->disable(), 0);
    EXPECT_EQ(endpoint_->status(), RdmaEndPoint::EP_DESTROYED);
    EXPECT_EQ(EndpointTestAccess::notificationBufferCount(*endpoint_), 0);
}

TEST_F(RdmaTeardownTest, EndpointDestructorStopsOnLiveQp) {
    ASSERT_DEATH(
        {
            fail_qp = true;
            endpoint_.reset();
        },
        "Cannot release endpoint buffers before native QP/MR teardown");
}

TEST_F(RdmaTeardownTest, EndpointDestructorStopsOnRegisteredMemory) {
    ASSERT_DEATH(
        {
            fail_mr = true;
            endpoint_.reset();
        },
        "Cannot release endpoint buffers before native QP/MR teardown");
}

TEST_F(RdmaTeardownTest, ContextDestructorStopsOnFailedEndpointTeardown) {
    ASSERT_DEATH(
        {
            bindStore();
            fail_qp = true;
            context_.reset();
        },
        "Cannot destroy RDMA context with live endpoint resources");
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
