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

// Regression tests for kvcache-ai/Mooncake#6079:
// Classic UB transport must mark deleted endpoints inactive, destroy URMA
// jetties/imported jetties/wr_depth_list_ on reclaim, drain waiting_list_
// periodically from UbWorkerPool::monitorWorker(), and keep deconstruct()
// idempotent across deleteEndpointByPtr() / reclaimEndpoint() / destroy().

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common.h"
#include "config.h"
#include "error.h"
#include "topology.h"
#include "transfer_metadata.h"
#include "transport/kunpeng_transport/ub_context.h"
#include "transport/kunpeng_transport/ub_endpoint.h"
#include "transport/kunpeng_transport/ub_transport.h"
#include "transport/kunpeng_transport/urma/urma_endpoint.h"

#ifdef USE_MOCK_URMA
extern "C" {
size_t mock_urma_live_jetty_count(void);
size_t mock_urma_live_target_jetty_count(void);
uint64_t mock_urma_unbind_jetty_count(void);
}
#endif

namespace mooncake {

class UbTransportTestPeer {
   public:
    static void bindMetadata(UbTransport& transport,
                             std::shared_ptr<TransferMetadata> metadata,
                             std::string local_server_name) {
        transport.metadata_ = std::move(metadata);
        transport.local_server_name_ = std::move(local_server_name);
    }

    static std::shared_ptr<UbContext> contextAt(UbTransport& transport,
                                                size_t index) {
        if (index >= transport.context_list_.size()) return nullptr;
        return transport.context_list_[index];
    }
};

}  // namespace mooncake

namespace mooncake {
namespace {

constexpr char kMockDevice[] = "mock_urma_device";

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* prev = std::getenv(name);
        if (prev != nullptr) {
            had_prev_ = true;
            prev_value_ = prev;
        }
        if (value != nullptr) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~ScopedEnvVar() {
        if (had_prev_) {
            setenv(name_.c_str(), prev_value_.c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    bool had_prev_ = false;
    std::string prev_value_;
};

template <typename Pred>
bool waitUntil(Pred&& pred, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return pred();
}

// Lightweight fake UbEndPoint for deterministic UbSIEVEEndpointStore testing
// without URMA hardware.
class CountingUbEndPoint final : public UbEndPoint {
   public:
    struct Counters {
        std::atomic<int> construct_calls{0};
        std::atomic<int> deconstruct_calls{0};
        std::atomic<int> dtor_calls{0};
    };

    CountingUbEndPoint(std::shared_ptr<Counters> counters,
                       std::function<void()> on_dtor = nullptr)
        : counters_(std::move(counters)), on_dtor_(std::move(on_dtor)) {}

    ~CountingUbEndPoint() override {
        if (on_dtor_) on_dtor_();
        deconstruct();
        counters_->dtor_calls.fetch_add(1, std::memory_order_relaxed);
    }

    int construct(GlobalConfig&) override {
        counters_->construct_calls.fetch_add(1, std::memory_order_relaxed);
        status_.store(UNCONNECTED, std::memory_order_relaxed);
        return 0;
    }

    int deconstruct() override {
        RWSpinlock::WriteGuard guard(lock_);
        if (deconstructed_) return 0;
        deconstructed_ = true;
        active_ = false;
        counters_->deconstruct_calls.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }

    void setPeerNicPath(const std::string& peer_nic_path) override {
        peer_nic_path_ = peer_nic_path;
    }

    int setupConnectionsByActive() override { return 0; }

    int setupConnectionsByPassive(const HandShakeDesc&,
                                  HandShakeDesc&) override {
        return 0;
    }

    bool hasOutstandingSlice() const override {
        RWSpinlock::ReadGuard guard(lock_);
        if (active_) return true;
        return outstanding_.load(std::memory_order_acquire) > 0;
    }

    int submitPostSend(std::vector<Transport::Slice*>&,
                       std::vector<Transport::Slice*>&) override {
        return 0;
    }

    const std::string toString() const override { return "CountingUbEndPoint"; }

    void setOutstanding(int count) {
        outstanding_.store(count, std::memory_order_release);
    }

   private:
    void disconnectUnlocked() override {}

    std::shared_ptr<Counters> counters_;
    std::function<void()> on_dtor_;
    std::atomic<int> outstanding_{0};
    bool deconstructed_ = false;
};

class StubUbContext final : public UbContext {
   public:
    StubUbContext(UbTransport& engine,
                  std::shared_ptr<CountingUbEndPoint::Counters> counters,
                  std::function<void()> on_dtor = nullptr)
        : UbContext(engine, "stub_ub", 4),
          counters_(std::move(counters)),
          on_dtor_(std::move(on_dtor)) {}

    std::shared_ptr<UbEndPoint> makeEndpoint() override {
        auto ep = std::make_shared<CountingUbEndPoint>(counters_, on_dtor_);
        last_created = ep;
        return ep;
    }

    int buildLocalBufferDesc(uint64_t, UbTransport::BufferDesc&) override {
        return 0;
    }
    void* localSegWithIndex(unsigned) override { return nullptr; }
    int registerMemoryRegion(uint64_t, size_t) override { return 0; }
    int unregisterMemoryRegion(uint64_t) override { return 0; }
    int doProcessContextEvents() override { return 0; }
    void* retrieveRemoteSeg(const std::string&) override { return nullptr; }
    int openDevice(const std::string&, uint8_t, int&) override { return 0; }
    int poll(int, Transport::Slice**, int& num_failed,
             std::unordered_map<volatile int*, int>&, int) override {
        num_failed = 0;
        return 0;
    }
    volatile int* outstandingCount(int) override { return &outstanding_; }
    int jfcCount() override { return 1; }
    int submitPostSend(const std::vector<Transport::Slice*>&) override {
        return 0;
    }
    int getAsyncFd() override { return -1; }
    std::string getEid() override {
        return "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:01";
    }
    std::string toString() override { return "StubUbContext"; }

    std::weak_ptr<CountingUbEndPoint> last_created;

   private:
    int construct(GlobalConfig&) override { return 0; }
    int deconstruct() override { return 0; }

    std::shared_ptr<CountingUbEndPoint::Counters> counters_;
    std::function<void()> on_dtor_;
    int outstanding_ = 0;
};

struct StubStoreHarness {
    std::shared_ptr<TransferMetadata> metadata;
    std::unique_ptr<UbTransport> transport;
    std::shared_ptr<CountingUbEndPoint::Counters> counters;

    StubStoreHarness() {
        metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        transport = std::make_unique<UbTransport>();
        UbTransportTestPeer::bindMetadata(*transport, metadata, "stub-local:0");
        counters = std::make_shared<CountingUbEndPoint::Counters>();
    }
};

TEST(UbEndpointStoreTest, RetirementDoesNotWaitForHandshakeLock) {
    class Endpoint : public UrmaEndpoint {
       public:
        Endpoint() : UrmaEndpoint(nullptr) {}

        RWSpinlock& handshakeLock() { return lock_; }
    } endpoint;

    std::unique_lock<RWSpinlock> handshake(endpoint.handshakeLock());
    auto retire = std::async(std::launch::async, [&] {
        endpoint.set_active(false);
        return endpoint.hasOutstandingSlice();
    });
    const auto status = retire.wait_for(std::chrono::seconds(2));
    handshake.unlock();

    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_TRUE(retire.get());
    EXPECT_FALSE(endpoint.active());
    EXPECT_FALSE(endpoint.hasOutstandingSlice());
}

// Store-level tests work identically in both mock_urma and real-URMA builds.
TEST(UbEndpointStoreTest,
     DeleteEndpointMarksInactiveAndDestroysOutsideStoreLock) {
    StubStoreHarness harness;
    UbSIEVEEndpointStore store(/*max_size=*/4);

    // Verify endpoint destruction during reclaimEndpoint() runs AFTER
    // endpoint_map_lock_ is released: re-entering store.getEndpoint() inside
    // the destructor would deadlock on the non-reentrant RWSpinlock otherwise.
    std::atomic<bool> reentered_store_in_dtor{false};
    StubUbContext ctx(*harness.transport, harness.counters, [&]() {
        EXPECT_EQ(store.getEndpoint("probe@ub0"), nullptr);
        reentered_store_in_dtor.store(true, std::memory_order_release);
    });

    {
        auto ep = store.insertEndpoint("peerA@ub0", &ctx);
        ASSERT_NE(ep, nullptr);
        EXPECT_TRUE(ep->active());
        EXPECT_EQ(store.getSize(), 1u);
        EXPECT_EQ(store.waitingListSize(), 0u);

        ASSERT_EQ(store.deleteEndpoint("peerA@ub0"), 0);
        EXPECT_FALSE(ep->active());
        EXPECT_EQ(store.getSize(), 0u);
        EXPECT_EQ(store.waitingListSize(), 1u);
    }

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 1);
    EXPECT_EQ(harness.counters->dtor_calls.load(), 1);
    EXPECT_TRUE(reentered_store_in_dtor.load());
}

TEST(UbEndpointStoreTest, OutstandingSliceDelaysReclaimUntilCleared) {
    StubStoreHarness harness;
    UbSIEVEEndpointStore store(/*max_size=*/4);
    StubUbContext ctx(*harness.transport, harness.counters);

    auto ep = store.insertEndpoint("peerA@ub0", &ctx);
    ASSERT_NE(ep, nullptr);
    auto counting_ep = std::dynamic_pointer_cast<CountingUbEndPoint>(ep);
    ASSERT_NE(counting_ep, nullptr);
    counting_ep->setOutstanding(2);

    ASSERT_EQ(store.deleteEndpoint("peerA@ub0"), 0);
    EXPECT_FALSE(ep->active());
    EXPECT_TRUE(ep->hasOutstandingSlice());

    // Release our local reference except for counting_ep; first check reclaim
    // keeps it in waiting_list_ while outstanding > 0.
    ep.reset();
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 1u);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 0);
    EXPECT_EQ(harness.counters->dtor_calls.load(), 0);

    // Clear outstanding work requests and drop our test handle; reclaim must
    // now destroy the endpoint.
    counting_ep->setOutstanding(0);
    EXPECT_FALSE(counting_ep->hasOutstandingSlice());
    counting_ep.reset();

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 1);
    EXPECT_EQ(harness.counters->dtor_calls.load(), 1);
}

TEST(UbEndpointStoreTest, DeleteEndpointByPtrReclaimAndDestroyNoDoubleFree) {
    StubStoreHarness harness;
    UbSIEVEEndpointStore store(/*max_size=*/4);
    StubUbContext ctx(*harness.transport, harness.counters);

    auto ep1 = store.insertEndpoint("peer1@ub0", &ctx);
    auto ep2 = store.insertEndpoint("peer2@ub0", &ctx);
    ASSERT_NE(ep1, nullptr);
    ASSERT_NE(ep2, nullptr);

    auto c1 = std::dynamic_pointer_cast<CountingUbEndPoint>(ep1);
    ASSERT_NE(c1, nullptr);
    c1->setOutstanding(1);

    // deleteEndpointByPtr must NOT eagerly call deconstruct() while slices are
    // still in flight; it marks inactive and queues for deferred reclaim.
    ASSERT_EQ(store.deleteEndpointByPtr(ep1.get()), 0);
    EXPECT_FALSE(ep1->active());
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 0);
    EXPECT_EQ(store.waitingListSize(), 1u);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 1u);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 0);

    c1->setOutstanding(0);
    ep1.reset();
    c1.reset();
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 1);
    EXPECT_EQ(harness.counters->dtor_calls.load(), 1);

    // Delete ep2 by ptr and go straight into store.destroy() without calling
    // reclaimEndpoint() first. Both destroy() and subsequent
    // ~CountingUbEndPoint must be idempotent.
    ASSERT_EQ(store.deleteEndpointByPtr(ep2.get()), 0);
    EXPECT_FALSE(ep2->active());
    ep2.reset();

    ASSERT_EQ(store.destroy(), 0);
    EXPECT_EQ(store.getSize(), 0u);
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 2);
    EXPECT_EQ(harness.counters->dtor_calls.load(), 2);

    // Repeated reclaimEndpoint() and destroy() after teardown are no-ops.
    store.reclaimEndpoint();
    ASSERT_EQ(store.destroy(), 0);
    EXPECT_EQ(harness.counters->deconstruct_calls.load(), 2);
}

TEST(UbEndpointStoreTest, EvictEndpointWithMaxSizeOneReclaimsSafely) {
    StubStoreHarness harness;
    UbSIEVEEndpointStore store(/*max_size=*/1);
    StubUbContext ctx(*harness.transport, harness.counters);

    for (int i = 0; i < 4; ++i) {
        auto ep =
            store.insertEndpoint("peer" + std::to_string(i) + "@ub0", &ctx);
        ASSERT_NE(ep, nullptr);
        ep.reset();
        store.reclaimEndpoint();
        EXPECT_EQ(store.getSize(), 1u);
        EXPECT_EQ(store.waitingListSize(), 0u);
    }
    EXPECT_EQ(harness.counters->dtor_calls.load(), 3);
    ASSERT_EQ(store.destroy(), 0);
    EXPECT_EQ(harness.counters->dtor_calls.load(), 4);
}

#ifdef USE_MOCK_URMA

struct MockUbTransportHarness {
    std::shared_ptr<Topology> topology;
    std::shared_ptr<TransferMetadata> metadata;
    std::unique_ptr<UbTransport> transport;
    std::shared_ptr<UbContext> context;
    std::string server_name;

    bool init(const char* trans_mode = nullptr) {
        ScopedEnvVar mode_guard("MC_UB_TRANS_MODE", trans_mode);
        topology = std::make_shared<Topology>();
        if (topology->parse(R"({"cpu:0": [["mock_urma_device"], []]})") != 0) {
            return false;
        }
        metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        TransferMetadata::RpcMetaDesc rpc_meta{};
        rpc_meta.ip_or_host_name = "127.0.0.1";
        rpc_meta.rpc_port = 0;
        rpc_meta.sockfd = -1;
        server_name = "127.0.0.1:0";
        if (metadata->addRpcMetaEntry(server_name, rpc_meta) != 0) {
            return false;
        }
        transport = std::make_unique<UbTransport>();
        if (transport->install(server_name, metadata, topology) != 0) {
            return false;
        }
        context = UbTransportTestPeer::contextAt(*transport, 0);
        return context != nullptr;
    }

    int passiveConnectSelf(const std::string& peer_nic_path) {
        TransferMetadata::HandShakeDesc peer, reply;
        peer.local_nic_path = peer_nic_path;
        peer.peer_nic_path = MakeNicPath(server_name, kMockDevice);
        peer.jetty_num.assign(globalConfig().num_jetty_per_ep, 1u);
        return transport->onSetupConnections(peer, reply);
    }

    void addPeerSegment(Transport::SegmentID seg_id,
                        const std::string& peer_server) {
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = peer_server;
        desc->protocol = "ub";
        desc->topology = *topology;
        TransferMetadata::DeviceDesc dev;
        dev.name = kMockDevice;
        dev.eid = context->getEid();
        desc->devices.push_back(dev);
        metadata->addLocalSegment(seg_id, peer_server, std::move(desc));
    }
};

TEST(UbEndpointReclaimMockUrmaTest,
     PeerReconnectDeleteEndpointReclaimsJettiesRC) {
    MockUbTransportHarness harness;
    ASSERT_TRUE(harness.init(/*trans_mode=*/nullptr));
    EXPECT_FALSE(harness.transport->rmMode());

    const size_t num_jetties = globalConfig().num_jetty_per_ep;
    const std::string peer_server = "10.0.0.2:12345";
    const std::string peer_nic = MakeNicPath(peer_server, kMockDevice);
    harness.addPeerSegment(10, peer_server);

    ASSERT_EQ(mock_urma_live_jetty_count(), 0u);
    ASSERT_EQ(mock_urma_live_target_jetty_count(), 0u);

    const uint64_t unbind_before = mock_urma_unbind_jetty_count();
    ASSERT_EQ(harness.passiveConnectSelf(peer_nic), 0);
    EXPECT_EQ(mock_urma_live_jetty_count(), num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), num_jetties);

    // A new passive handshake from the same peer must retire the previous
    // endpoint. Both jetty counts must stay bounded at one endpoint's worth.
    constexpr int kReconnects = 5;
    for (int i = 0; i < kReconnects; ++i) {
        ASSERT_EQ(harness.passiveConnectSelf(peer_nic), 0);
        EXPECT_EQ(harness.context->waitingListSize(), 0u);
        EXPECT_EQ(mock_urma_live_jetty_count(), num_jetties);
        EXPECT_EQ(mock_urma_live_target_jetty_count(), num_jetties);
    }
    EXPECT_GE(mock_urma_unbind_jetty_count(),
              unbind_before + kReconnects * num_jetties);

    // Final delete + reclaim must release every jetty before transport
    // teardown.
    ASSERT_EQ(harness.context->deleteEndpoint(peer_nic), 0);
    harness.context->reclaimEndpoints();
    EXPECT_EQ(harness.context->waitingListSize(), 0u);
    EXPECT_EQ(mock_urma_live_jetty_count(), 0u);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), 0u);
}

TEST(UbEndpointReclaimMockUrmaTest,
     MonitorWorkerReclaimsQuiescentEndpointWithoutNewInserts) {
    MockUbTransportHarness harness;
    ASSERT_TRUE(harness.init(/*trans_mode=*/nullptr));

    const size_t num_jetties = globalConfig().num_jetty_per_ep;
    const std::string peer_server = "10.0.0.3:12345";
    const std::string peer_nic = MakeNicPath(peer_server, kMockDevice);
    harness.addPeerSegment(11, peer_server);

    ASSERT_EQ(harness.passiveConnectSelf(peer_nic), 0);
    ASSERT_EQ(mock_urma_live_jetty_count(), num_jetties);
    ASSERT_EQ(mock_urma_live_target_jetty_count(), num_jetties);

    // Delete without inserting any new endpoint or calling reclaimEndpoints().
    ASSERT_EQ(harness.context->deleteEndpoint(peer_nic), 0);
    ASSERT_EQ(harness.context->waitingListSize(), 1u);

    // UbWorkerPool::monitorWorker() runs reclaimEndpoints() every ~1s.
    const bool reclaimed = waitUntil(
        [&]() {
            return harness.context->waitingListSize() == 0u &&
                   mock_urma_live_jetty_count() == 0u &&
                   mock_urma_live_target_jetty_count() == 0u;
        },
        std::chrono::seconds(5));
    EXPECT_TRUE(reclaimed)
        << "monitorWorker did not reclaim quiescent UB endpoint within 5s "
           "(waiting="
        << harness.context->waitingListSize()
        << ", live_jetties=" << mock_urma_live_jetty_count()
        << ", live_target_jetties=" << mock_urma_live_target_jetty_count()
        << ")";
}

TEST(UbEndpointReclaimMockUrmaTest,
     OutstandingWrDelaysUrmaEndpointReclaimUntilPolled) {
    MockUbTransportHarness harness;
    ASSERT_TRUE(harness.init(/*trans_mode=*/nullptr));

    const size_t num_jetties = globalConfig().num_jetty_per_ep;
    const std::string peer_server = "10.0.0.4:12345";
    const std::string peer_nic = MakeNicPath(peer_server, kMockDevice);
    harness.addPeerSegment(12, peer_server);

    ASSERT_EQ(harness.passiveConnectSelf(peer_nic), 0);
    auto ep = harness.context->endpoint(peer_nic);
    ASSERT_NE(ep, nullptr);

    // Post a slice directly to UrmaEndpoint (bypassing UbWorkerPool's
    // submitted_slice_count_, so transferWorker does not auto-poll it).
    std::vector<uint8_t> buf(4096, 0xAB);
    ASSERT_EQ(harness.transport->registerLocalMemory(buf.data(), buf.size(),
                                                     "cpu:0", true, true),
              0);
    Transport::TransferTask task{};
    Transport::Slice slice{};
    slice.source_addr = buf.data();
    slice.length = buf.size();
    slice.opcode = Transport::TransferRequest::WRITE;
    slice.ub.dest_addr = reinterpret_cast<uint64_t>(buf.data());
    slice.ub.l_seg = harness.context->localSegWithIndex(0);
    slice.ub.r_seg = slice.ub.l_seg;
    slice.task = &task;
    task.slice_count = 1;

    std::vector<Transport::Slice*> to_send = {&slice};
    std::vector<Transport::Slice*> failed;
    ASSERT_EQ(ep->submitPostSend(to_send, failed), 0);
    ASSERT_TRUE(to_send.empty());
    ASSERT_TRUE(failed.empty());
    ASSERT_NE(slice.ub.jetty_depth, nullptr);
    EXPECT_EQ(*slice.ub.jetty_depth, 1);

    // Delete endpoint while the WR is still outstanding.
    ASSERT_EQ(harness.context->deleteEndpoint(peer_nic), 0);
    EXPECT_FALSE(ep->active());
    EXPECT_TRUE(ep->hasOutstandingSlice());
    ep.reset();

    // Reclaim must NOT destroy the endpoint while wr_depth_list_ > 0.
    harness.context->reclaimEndpoints();
    EXPECT_EQ(harness.context->waitingListSize(), 1u);
    EXPECT_EQ(mock_urma_live_jetty_count(), num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), num_jetties);

    // Drain the completion from JFC and update wr_depth_list_ /
    // jfc_outstanding_ just like UbWorkerPool::performPoll().
    std::unordered_map<volatile int*, int> jetty_depth_set;
    Transport::Slice* failed_slices[8];
    int total_polled = 0;
    for (int jfc_idx = 0; jfc_idx < harness.context->jfcCount(); ++jfc_idx) {
        int num_failed = 0;
        int n = harness.context->poll(8, failed_slices, num_failed,
                                      jetty_depth_set, jfc_idx);
        ASSERT_GE(n, 0);
        if (n > 0) {
            __sync_fetch_and_sub(harness.context->outstandingCount(jfc_idx), n);
            total_polled += n;
        }
    }
    ASSERT_EQ(total_polled, 1);
    for (auto& entry : jetty_depth_set) {
        __sync_fetch_and_sub(entry.first, entry.second);
    }

    // Now the endpoint is quiescent and reclaimEndpoints() must free its
    // jetties and imported jetties.
    harness.context->reclaimEndpoints();
    EXPECT_EQ(harness.context->waitingListSize(), 0u);
    EXPECT_EQ(mock_urma_live_jetty_count(), 0u);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), 0u);

    EXPECT_EQ(harness.transport->unregisterLocalMemory(buf.data(), false), 0);
}

TEST(UbEndpointReclaimMockUrmaTest,
     DeleteEndpointByPtrReclaimDestroyAndUnconstructedDtorAreIdempotent) {
    MockUbTransportHarness harness;
    ASSERT_TRUE(harness.init(/*trans_mode=*/nullptr));

    const size_t num_jetties = globalConfig().num_jetty_per_ep;
    const std::string peer1_srv = "10.0.0.5:12345";
    const std::string peer2_srv = "10.0.0.6:12345";
    const std::string peer3_srv = "10.0.0.7:12345";
    const std::string peer1_nic = MakeNicPath(peer1_srv, kMockDevice);
    const std::string peer2_nic = MakeNicPath(peer2_srv, kMockDevice);
    const std::string peer3_nic = MakeNicPath(peer3_srv, kMockDevice);
    harness.addPeerSegment(13, peer1_srv);
    harness.addPeerSegment(14, peer2_srv);
    harness.addPeerSegment(15, peer3_srv);

    // Unconstructed UrmaEndpoint must destruct safely (wr_depth_list_ == null).
    {
        auto urma_ctx = std::dynamic_pointer_cast<UrmaContext>(harness.context);
        ASSERT_NE(urma_ctx, nullptr);
        UrmaEndpoint unconstructed(urma_ctx.get());
        EXPECT_FALSE(unconstructed.hasOutstandingSlice() &&
                     !unconstructed.active());
        unconstructed.set_active(false);
        EXPECT_FALSE(unconstructed.hasOutstandingSlice());
        EXPECT_EQ(unconstructed.deconstruct(), 0);
    }

    ASSERT_EQ(harness.passiveConnectSelf(peer1_nic), 0);
    ASSERT_EQ(harness.passiveConnectSelf(peer2_nic), 0);
    ASSERT_EQ(harness.passiveConnectSelf(peer3_nic), 0);
    EXPECT_EQ(mock_urma_live_jetty_count(), 3 * num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), 3 * num_jetties);

    // 1. deleteEndpointByPtr + reclaimEndpoints frees peer1's jetties.
    {
        auto ep1 = harness.context->endpoint(peer1_nic);
        ASSERT_NE(ep1, nullptr);
        ASSERT_EQ(harness.context->deleteEndpointByPtr(ep1.get()), 0);
        EXPECT_FALSE(ep1->active());
    }
    harness.context->reclaimEndpoints();
    EXPECT_EQ(harness.context->waitingListSize(), 0u);
    EXPECT_EQ(mock_urma_live_jetty_count(), 2 * num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), 2 * num_jetties);

    // 2. Manual repeated deconstruct() + deleteEndpointByPtr + reclaimEndpoints
    // on peer2 must not double-free.
    {
        auto ep2 = harness.context->endpoint(peer2_nic);
        ASSERT_NE(ep2, nullptr);
        EXPECT_EQ(ep2->deconstruct(), 0);
        EXPECT_EQ(ep2->deconstruct(), 0);
        ASSERT_EQ(harness.context->deleteEndpointByPtr(ep2.get()), 0);
    }
    harness.context->reclaimEndpoints();
    EXPECT_EQ(harness.context->waitingListSize(), 0u);
    EXPECT_EQ(mock_urma_live_jetty_count(), num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), num_jetties);

    // 3. deleteEndpointByPtr on peer3 left in waiting_list_ until
    // ~UbTransport() -> UrmaContext::~UrmaContext() -> destroy() +
    // ~UrmaEndpoint().
    {
        auto ep3 = harness.context->endpoint(peer3_nic);
        ASSERT_NE(ep3, nullptr);
        ASSERT_EQ(harness.context->deleteEndpointByPtr(ep3.get()), 0);
    }
    // Destroy harness explicitly and check clean teardown.
    harness.context.reset();
    harness.transport.reset();
}

TEST(UbEndpointReclaimMockUrmaTest,
     RmModeDeconstructAndDisconnectUnimportWithoutUnbind) {
    MockUbTransportHarness harness;
    ASSERT_TRUE(harness.init(/*trans_mode=*/"rm"));
    ASSERT_TRUE(harness.transport->rmMode());

    const size_t num_jetties = globalConfig().num_jetty_per_ep;
    const std::string peer_server = "10.0.0.8:12345";
    const std::string peer_nic = MakeNicPath(peer_server, kMockDevice);
    harness.addPeerSegment(16, peer_server);

    const uint64_t unbind_before = mock_urma_unbind_jetty_count();
    ASSERT_EQ(harness.passiveConnectSelf(peer_nic), 0);
    EXPECT_EQ(mock_urma_live_jetty_count(), num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), num_jetties);

    // Disconnect twice in RM mode: first unimports, second is a safe no-op,
    // neither calls urma_unbind_jetty.
    {
        auto ep = harness.context->endpoint(peer_nic);
        ASSERT_NE(ep, nullptr);
        ep->disconnect();
        EXPECT_EQ(mock_urma_live_target_jetty_count(), 0u);
        ep->disconnect();
        EXPECT_EQ(mock_urma_live_target_jetty_count(), 0u);
    }

    // Reconnect and then delete + reclaim.
    ASSERT_EQ(harness.passiveConnectSelf(peer_nic), 0);
    EXPECT_EQ(mock_urma_live_jetty_count(), num_jetties);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), num_jetties);

    ASSERT_EQ(harness.context->deleteEndpoint(peer_nic), 0);
    harness.context->reclaimEndpoints();
    EXPECT_EQ(harness.context->waitingListSize(), 0u);
    EXPECT_EQ(mock_urma_live_jetty_count(), 0u);
    EXPECT_EQ(mock_urma_live_target_jetty_count(), 0u);
    EXPECT_EQ(mock_urma_unbind_jetty_count(), unbind_before);
}

#endif  // USE_MOCK_URMA

}  // namespace
}  // namespace mooncake
