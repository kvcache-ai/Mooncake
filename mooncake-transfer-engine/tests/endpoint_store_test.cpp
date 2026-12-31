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

// Regression coverage for #1845. Asserts that
// SIEVEEndpointStore::reclaimEndpoint drains quiescent entries from
// waiting_list_ without requiring a subsequent insertEndpoint call. This is the
// invariant the periodic-reclaim tick in monitorWorker depends on.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "config.h"
#include "error.h"
#include "transport/rdma_transport/endpoint_store.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_endpoint.h"
#include "transport/rdma_transport/rdma_transport.h"

#if defined(__has_feature)
#define MC_HAS_FEATURE(x) __has_feature(x)
#else
#define MC_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || MC_HAS_FEATURE(address_sanitizer)
#include <sanitizer/lsan_interface.h>
#define MC_LSAN_IGNORE_OBJECT(p) __lsan_ignore_object(p)
#else
#define MC_LSAN_IGNORE_OBJECT(p) ((void)(p))
#endif

using namespace mooncake;

namespace mooncake {
class RdmaEndPointTestPeer {
   public:
    static void setLastUsedTs(RdmaEndPoint& ep, uint64_t ts) {
        ep.last_used_ts_.store(ts, std::memory_order_release);
    }

    static void setStatus(RdmaEndPoint& ep, RdmaEndPoint::Status status) {
        RWSpinlock::WriteGuard guard(ep.lock_);
        ep.status_.store(status, std::memory_order_relaxed);
    }

    static RdmaEndPoint::Status status(const RdmaEndPoint& ep) {
        return ep.status_.load(std::memory_order_relaxed);
    }

    static void attachDummyWrDepth(RdmaEndPoint& ep, int wr_depth) {
        RWSpinlock::WriteGuard guard(ep.lock_);
        delete[] ep.wr_depth_list_;
        ep.qp_list_.assign(1, nullptr);
        ep.wr_depth_list_ = new std::atomic<int>[1]();
        ep.wr_depth_list_[0].store(wr_depth, std::memory_order_relaxed);
    }

    static void setWrDepth(RdmaEndPoint& ep, int wr_depth) {
        RWSpinlock::WriteGuard guard(ep.lock_);
        ASSERT_NE(ep.wr_depth_list_, nullptr);
        ep.wr_depth_list_[0].store(wr_depth, std::memory_order_release);
    }

    static int setupConnectionsByPassive(
        RdmaEndPoint& ep, const TransferMetadata::HandShakeDesc& peer,
        TransferMetadata::HandShakeDesc& local) {
        return ep.setupConnectionsByPassive(peer, local);
    }
};
}  // namespace mooncake

namespace {

// Build an RdmaEndPoint that owns zero QPs and has active_=false. construct()
// is deliberately not called — the store's reclaim logic only inspects
// hasOutstandingSlice(), which for an endpoint with empty qp_list_ returns
// whatever active_ is.
std::shared_ptr<RdmaEndPoint> makeQuiescentEndpoint(RdmaContext& ctx) {
    auto ep = std::make_shared<RdmaEndPoint>(ctx);
    ep->set_active(false);
    return ep;
}

std::shared_ptr<RdmaEndPoint> makeActiveEndpoint(RdmaContext& ctx) {
    // Default ctor leaves active_=true.
    return std::make_shared<RdmaEndPoint>(ctx);
}

class EndpointStoreTest : public ::testing::Test {
   protected:
    // Leaked on purpose: RdmaTransport's destructor dereferences metadata_,
    // which is null when the engine was never init()ed. We only need a live
    // reference for RdmaContext's constructor; the engine object is otherwise
    // unused by the reclaim logic under test.
    RdmaTransport* transport_ = nullptr;
    std::unique_ptr<RdmaContext> ctx_;

    void SetUp() override {
        transport_ = new RdmaTransport();
        // Intentional leak: ~RdmaTransport dereferences metadata_, which is
        // null until install(). Marking it ignored keeps LSAN under ASAN
        // builds from flagging this one allocation while still catching
        // real leaks elsewhere.
        MC_LSAN_IGNORE_OBJECT(transport_);
        ctx_ = std::make_unique<RdmaContext>(*transport_, "unused");
    }
};

// The core invariant behind #1845's fix: reclaimEndpoint must drain quiescent
// entries on its own, without needing a subsequent insertEndpoint to trigger
// it. Before the fix, reclaim ran only on insertion, so if insertions stopped
// (e.g., all peers died), waiting_list_ grew unboundedly. The periodic tick
// from monitorWorker calls this method every second; this test asserts its
// contract in isolation.
TEST_F(EndpointStoreTest, ReclaimDrainsQuiescentEntries) {
    SIEVEEndpointStore store(/*max_size=*/4);

    constexpr size_t kN = 10;
    for (size_t i = 0; i < kN; ++i) {
        store.testOnlyInsertWaiting(makeQuiescentEndpoint(*ctx_));
    }
    EXPECT_EQ(store.waitingListSize(), kN);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u)
        << "reclaimEndpoint must drain quiescent entries with no insertion "
           "prerequisite";
}

// Negative control: reclaim must leave entries in place if they still report
// outstanding slices. Ensures we didn't break the hasOutstandingSlice gate.
TEST_F(EndpointStoreTest, ReclaimLeavesActiveEntries) {
    SIEVEEndpointStore store(4);

    store.testOnlyInsertWaiting(makeActiveEndpoint(*ctx_));
    store.testOnlyInsertWaiting(makeActiveEndpoint(*ctx_));
    store.testOnlyInsertWaiting(makeQuiescentEndpoint(*ctx_));
    EXPECT_EQ(store.waitingListSize(), 3u);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 2u)
        << "reclaim should drop only the quiescent endpoint, keep the two "
           "active ones";
}

TEST_F(EndpointStoreTest, ReclaimIsIdempotentWhenEmpty) {
    SIEVEEndpointStore store(4);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);

    store.testOnlyInsertWaiting(makeQuiescentEndpoint(*ctx_));
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);

    store.reclaimEndpoint();  // second call is a no-op
    EXPECT_EQ(store.waitingListSize(), 0u);
}

// Demonstrates the #1845 failure mode: once insertions stop but evictions
// keep landing in the waiting list, nothing drains them without an explicit
// reclaim call. Before this fix, reclaimEndpoint ran only from insertEndpoint,
// so "many evictions, no new peers to connect to" meant waiting_list_ grew
// without bound. This test simulates that workload without any RDMA or
// scheduler; the assertion is a strict "zero reclaim calls leaves the leak
// at its peak."
TEST_F(EndpointStoreTest, LeakManifestsWithoutReclaimCall) {
    SIEVEEndpointStore store(/*max_size=*/4);

    constexpr size_t kEvictions = 1118;  // match reporter's eviction count
    for (size_t i = 0; i < kEvictions; ++i) {
        store.testOnlyInsertWaiting(makeQuiescentEndpoint(*ctx_));
    }

    // Without a reclaim call the leak is at its peak.
    EXPECT_EQ(store.waitingListSize(), kEvictions)
        << "baseline confirmation: waiting_list_ accumulates as expected";

    // The fix is a 1 Hz invocation of this single method from monitorWorker.
    // One call is enough to drain the entire backlog (because the entries are
    // quiescent by the time the peer-death path finishes). This is the
    // invariant the PR relies on.
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u)
        << "a single reclaim call drains the full backlog once insertions "
           "stop; this is what the periodic tick in monitorWorker provides";
}

// Guards against a future regression that re-breaks the reclaim contract —
// e.g., someone changing reclaimEndpoint to no-op when endpoint_map_ is
// empty, on the incorrect assumption that reclaim only runs from
// insertEndpoint. Walking 1000 quiescent entries should still drain them.
TEST_F(EndpointStoreTest, ReclaimDoesNotRequireActiveMap) {
    SIEVEEndpointStore store(4);
    EXPECT_EQ(store.getSize(), 0u);  // endpoint_map_ empty

    for (size_t i = 0; i < 1000; ++i) {
        store.testOnlyInsertWaiting(makeQuiescentEndpoint(*ctx_));
    }
    EXPECT_EQ(store.getSize(), 0u);  // still empty
    EXPECT_EQ(store.waitingListSize(), 1000u);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
}

TEST_F(EndpointStoreTest,
       StaleRawPointerLookupAndDeleteStressDoesNotDereference) {
    SIEVEEndpointStore store(4);
    auto sentinel = makeQuiescentEndpoint(*ctx_);
    std::vector<RdmaEndPoint*> stale_ptrs;
    stale_ptrs.reserve(1000);

    for (size_t i = 0; i < 1000; ++i) {
        auto endpoint = makeQuiescentEndpoint(*ctx_);
        const std::string peer_nic_path = "peer@" + std::to_string(i);
        store.testOnlyInsertEndpoint(peer_nic_path, endpoint);
        stale_ptrs.push_back(endpoint.get());
        EXPECT_EQ(endpoint, store.getEndpointByPtr(endpoint.get()));
        EXPECT_EQ(0, store.deleteEndpointByPtr(endpoint.get()));
    }

    EXPECT_EQ(store.getSize(), 0u);
    EXPECT_EQ(store.waitingListSize(), 1000u);
    store.testOnlyInsertEndpoint("sentinel@peer", sentinel);
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(store.getSize(), 1u);

    // The endpoints were live in the store, deleted by raw pointer, then
    // reclaimed. The raw pointers are now stale while the sentinel keeps the
    // active map non-empty. Store APIs must compare pointer identity only;
    // dereferencing would be caught by ASan builds.
    for (auto* stale_ptr : stale_ptrs) {
        EXPECT_EQ(nullptr, store.getEndpointByPtr(stale_ptr));
        EXPECT_EQ(-1, store.deleteEndpointByPtr(stale_ptr));
    }
    EXPECT_EQ(sentinel, store.getEndpointByPtr(sentinel.get()));
}

class IdleEvictionEndpointStoreTest
    : public ::testing::TestWithParam<EndpointStoreType> {
   protected:
    RdmaTransport* transport_ = nullptr;
    std::unique_ptr<RdmaContext> ctx_;

    void SetUp() override {
        transport_ = new RdmaTransport();
        MC_LSAN_IGNORE_OBJECT(transport_);
        ctx_ = std::make_unique<RdmaContext>(*transport_, "unused");
    }

    std::unique_ptr<EndpointStore> makeStore(size_t max_size = 8) {
        if (GetParam() == EndpointStoreType::FIFO) {
            return std::make_unique<FIFOEndpointStore>(max_size);
        }
        return std::make_unique<SIEVEEndpointStore>(max_size);
    }

    void insertEndpoint(EndpointStore& store, const std::string& key,
                        std::shared_ptr<RdmaEndPoint> ep) {
        if (GetParam() == EndpointStoreType::FIFO) {
            static_cast<FIFOEndpointStore&>(store).testOnlyInsertEndpoint(
                key, std::move(ep));
        } else {
            static_cast<SIEVEEndpointStore&>(store).testOnlyInsertEndpoint(
                key, std::move(ep));
        }
    }
};

TEST_P(IdleEvictionEndpointStoreTest,
       EvictIdleRetiresUnusedEndpointsAndKeepsFreshOnes) {
    constexpr uint64_t kIdleWindowNs = 5ull * 1000000000ull;
    auto store = makeStore();
    auto departed = std::make_shared<RdmaEndPoint>(*ctx_);
    auto active = std::make_shared<RdmaEndPoint>(*ctx_);
    RdmaEndPointTestPeer::setStatus(*departed, RdmaEndPoint::CONNECTED);
    RdmaEndPointTestPeer::setStatus(*active, RdmaEndPoint::CONNECTED);
    insertEndpoint(*store, "10.0.0.1:12345@mlx5_0", departed);
    insertEndpoint(*store, "10.0.0.2:12345@mlx5_0", active);

    const uint64_t now = RdmaEndPoint::steadyNowNs();
    RdmaEndPointTestPeer::setLastUsedTs(
        *departed,
        now > 10ull * 1000000000ull ? now - 10ull * 1000000000ull : 0);
    active->noteUsed();
    ASSERT_EQ(store->getSize(), 2u);

    std::weak_ptr<RdmaEndPoint> departed_weak = departed;
    EXPECT_EQ(store->evictIdle(kIdleWindowNs), 1u);
    EXPECT_EQ(store->getSize(), 1u);
    EXPECT_EQ(store->getEndpoint("10.0.0.2:12345@mlx5_0"), active);
    EXPECT_EQ(store->getEndpoint("10.0.0.1:12345@mlx5_0"), nullptr);
    EXPECT_TRUE(departed->retired());
    EXPECT_EQ(store->waitingListSize(), 1u);

    store->reclaimEndpoint();
    EXPECT_EQ(store->waitingListSize(), 0u);
    EXPECT_EQ(RdmaEndPointTestPeer::status(*departed), RdmaEndPoint::DESTROYED);
    departed.reset();
    EXPECT_TRUE(departed_weak.expired());
}

TEST_P(IdleEvictionEndpointStoreTest, EvictIdleZeroTimeoutIsNoOp) {
    auto store = makeStore();
    auto ep = std::make_shared<RdmaEndPoint>(*ctx_);
    RdmaEndPointTestPeer::setStatus(*ep, RdmaEndPoint::CONNECTED);
    RdmaEndPointTestPeer::setLastUsedTs(*ep, 0);
    insertEndpoint(*store, "10.0.0.1:12345@mlx5_0", ep);

    EXPECT_EQ(store->evictIdle(0), 0u);
    EXPECT_EQ(store->getSize(), 1u);
    EXPECT_EQ(store->waitingListSize(), 0u);
}

TEST_P(IdleEvictionEndpointStoreTest,
       EvictIdleSkipsInflightWrAndConnectingEndpoints) {
    constexpr uint64_t kIdleWindowNs = 5ull * 1000000000ull;
    auto store = makeStore();
    auto inflight = std::make_shared<RdmaEndPoint>(*ctx_);
    auto connecting = std::make_shared<RdmaEndPoint>(*ctx_);
    RdmaEndPointTestPeer::setStatus(*inflight, RdmaEndPoint::CONNECTED);
    RdmaEndPointTestPeer::attachDummyWrDepth(*inflight, 1);
    RdmaEndPointTestPeer::setStatus(*connecting, RdmaEndPoint::CONNECTING);
    insertEndpoint(*store, "10.0.0.1:12345@mlx5_0", inflight);
    insertEndpoint(*store, "10.0.0.2:12345@mlx5_0", connecting);

    const uint64_t now = RdmaEndPoint::steadyNowNs();
    const uint64_t stale_ts =
        now > 10ull * 1000000000ull ? now - 10ull * 1000000000ull : 0;
    RdmaEndPointTestPeer::setLastUsedTs(*inflight, stale_ts);
    RdmaEndPointTestPeer::setLastUsedTs(*connecting, stale_ts);

    EXPECT_EQ(store->evictIdle(kIdleWindowNs), 0u);
    EXPECT_EQ(store->getSize(), 2u);

    // Once inflight WRs drain to zero, the idle endpoint can be retired and
    // reclaimed while the actively handshaking endpoint remains protected.
    RdmaEndPointTestPeer::setWrDepth(*inflight, 0);
    EXPECT_EQ(store->evictIdle(kIdleWindowNs), 1u);
    EXPECT_EQ(store->getSize(), 1u);
    EXPECT_EQ(store->getEndpoint("10.0.0.1:12345@mlx5_0"), nullptr);
    EXPECT_EQ(store->getEndpoint("10.0.0.2:12345@mlx5_0"), connecting);

    store->reclaimEndpoint();
    EXPECT_EQ(store->waitingListSize(), 0u);
    EXPECT_EQ(RdmaEndPointTestPeer::status(*inflight), RdmaEndPoint::DESTROYED);
}

TEST_P(IdleEvictionEndpointStoreTest,
       SetupConnectionsByPassiveRejectsRetiredEndpoint) {
    auto store = makeStore();
    const std::string peer = "10.0.0.1:12345@mlx5_0";
    auto ep = std::make_shared<RdmaEndPoint>(*ctx_);
    ep->setPeerNicPath(peer);
    RdmaEndPointTestPeer::setStatus(*ep, RdmaEndPoint::UNCONNECTED);
    insertEndpoint(*store, peer, ep);
    ASSERT_EQ(store->deleteEndpoint(peer), 0);
    ASSERT_TRUE(ep->retired());

    TransferMetadata::HandShakeDesc peer_desc;
    peer_desc.local_nic_path = peer;
    TransferMetadata::HandShakeDesc local_desc;
    EXPECT_EQ(RdmaEndPointTestPeer::setupConnectionsByPassive(*ep, peer_desc,
                                                              local_desc),
              ERR_ENDPOINT);
    EXPECT_TRUE(ep->retired());
}

INSTANTIATE_TEST_SUITE_P(AllStores, IdleEvictionEndpointStoreTest,
                         ::testing::Values(EndpointStoreType::FIFO,
                                           EndpointStoreType::SIEVE));

TEST_F(EndpointStoreTest, SieveEvictIdlePreservesHandAndCapacityEviction) {
    constexpr uint64_t kIdleWindowNs = 5ull * 1000000000ull;
    SIEVEEndpointStore store(/*max_size=*/4);
    const uint64_t now = RdmaEndPoint::steadyNowNs();
    const uint64_t stale_ts =
        now > 10ull * 1000000000ull ? now - 10ull * 1000000000ull : 0;

    std::vector<std::shared_ptr<RdmaEndPoint>> eps;
    for (int i = 0; i < 4; ++i) {
        auto ep = makeQuiescentEndpoint(*ctx_);
        RdmaEndPointTestPeer::setStatus(*ep, RdmaEndPoint::CONNECTED);
        RdmaEndPointTestPeer::setLastUsedTs(*ep, stale_ts);
        store.testOnlyInsertEndpoint("peer@" + std::to_string(i), ep);
        eps.push_back(std::move(ep));
    }
    // Advance SIEVE hand into the middle of fifo_list_ via capacity eviction.
    store.evictEndpoint();
    ASSERT_EQ(store.getSize(), 3u);
    store.reclaimEndpoint();
    ASSERT_EQ(store.waitingListSize(), 0u);

    // Evict all remaining idle endpoints (including the SIEVE hand target).
    EXPECT_EQ(store.evictIdle(kIdleWindowNs), 3u);
    EXPECT_EQ(store.getSize(), 0u);
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);

    // Subsequent capacity evictions must remain safe and consistent.
    for (int i = 0; i < 5; ++i) {
        auto ep = makeQuiescentEndpoint(*ctx_);
        RdmaEndPointTestPeer::setStatus(*ep, RdmaEndPoint::CONNECTED);
        store.testOnlyInsertEndpoint("fresh@" + std::to_string(i), ep);
    }
    store.evictEndpoint();
    store.evictEndpoint();
    EXPECT_EQ(store.getSize(), 3u);
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
}

}  // namespace
