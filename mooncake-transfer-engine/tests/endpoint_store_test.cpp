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
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "config.h"
#include "rdma_test_peers.h"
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
    static void setHasConnected(RdmaEndPoint& endpoint, bool value) {
        RWSpinlock::WriteGuard guard(endpoint.lock_);
        endpoint.has_connected_ = value;
    }
};

}  // namespace mooncake

namespace {

// Interpose libibverbs QP lifecycle verbs for this test binary so
// insertEndpoint() / beginDestroy() / finishDestroy() / destroyQP() can be
// exercised deterministically without RDMA hardware.
struct FakeVerbsState {
    std::mutex hook_mutex;
    std::function<void()> on_create_qp;
    std::function<void(int)> on_modify_qp;
    std::function<void()> on_destroy_qp;

    std::atomic<size_t> create_qp_calls{0};
    std::atomic<size_t> modify_qp_err_calls{0};
    std::atomic<size_t> destroy_qp_calls{0};
    std::atomic<size_t> live_qps{0};
    std::atomic<uint32_t> next_qp_num{1};

    std::mutex qp_mutex;
    std::unordered_set<ibv_qp*> allocated_qps;
};

FakeVerbsState& fakeVerbs() {
    static FakeVerbsState state;
    return state;
}

class FakeVerbsScope {
   public:
    FakeVerbsScope() {
        auto& state = fakeVerbs();
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        state.on_create_qp = nullptr;
        state.on_modify_qp = nullptr;
        state.on_destroy_qp = nullptr;
        state.create_qp_calls.store(0, std::memory_order_relaxed);
        state.modify_qp_err_calls.store(0, std::memory_order_relaxed);
        state.destroy_qp_calls.store(0, std::memory_order_relaxed);
    }

    ~FakeVerbsScope() { clearHooks(); }

    void setOnCreateQp(std::function<void()> fn) {
        auto& state = fakeVerbs();
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        state.on_create_qp = std::move(fn);
    }

    void setOnModifyQp(std::function<void(int)> fn) {
        auto& state = fakeVerbs();
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        state.on_modify_qp = std::move(fn);
    }

    void setOnDestroyQp(std::function<void()> fn) {
        auto& state = fakeVerbs();
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        state.on_destroy_qp = std::move(fn);
    }

    void clearHooks() {
        auto& state = fakeVerbs();
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        state.on_create_qp = nullptr;
        state.on_modify_qp = nullptr;
        state.on_destroy_qp = nullptr;
    }
};

// Probes whether store.getEndpoint() can acquire endpoint_map_lock_ without
// blocking. On timeout (e.g., if a regression holds the write lock across a
// verb or destructor), the thread is saved in `pending_threads` rather than
// detached so the caller joins it after the outer store operation releases the
// lock and before `store` is destroyed.
template <typename StoreType>
bool probeStoreReadLockUnlocked(StoreType& store,
                                std::vector<std::thread>& pending_threads,
                                std::mutex& pending_mutex) {
    auto done_promise = std::make_shared<std::promise<void>>();
    auto done_future = done_promise->get_future();
    std::thread reader([&store, done_promise]() {
        (void)store.getEndpoint("probe@nic0");
        done_promise->set_value();
    });
    const auto status = done_future.wait_for(std::chrono::seconds(2));
    if (status == std::future_status::ready) {
        reader.join();
        return true;
    }
    std::lock_guard<std::mutex> lock(pending_mutex);
    pending_threads.push_back(std::move(reader));
    return false;
}

}  // namespace

extern "C" struct ibv_qp* ibv_create_qp(struct ibv_pd* pd,
                                        struct ibv_qp_init_attr* attr) {
    auto& state = fakeVerbs();
    state.create_qp_calls.fetch_add(1, std::memory_order_relaxed);
    std::function<void()> hook;
    {
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        hook = state.on_create_qp;
    }
    if (hook) hook();

    auto* qp = new ibv_qp{};
    qp->pd = pd;
    qp->qp_num = state.next_qp_num.fetch_add(1, std::memory_order_relaxed);
    qp->qp_context = attr ? attr->qp_context : nullptr;
    {
        std::lock_guard<std::mutex> lock(state.qp_mutex);
        state.allocated_qps.insert(qp);
    }
    state.live_qps.fetch_add(1, std::memory_order_relaxed);
    return qp;
}

extern "C" int ibv_modify_qp(struct ibv_qp*, struct ibv_qp_attr* attr,
                             int attr_mask) {
    auto& state = fakeVerbs();
    const int target_state =
        (attr && (attr_mask & IBV_QP_STATE)) ? attr->qp_state : -1;
    if (target_state == IBV_QPS_ERR) {
        state.modify_qp_err_calls.fetch_add(1, std::memory_order_relaxed);
    }
    std::function<void(int)> hook;
    {
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        hook = state.on_modify_qp;
    }
    if (hook) hook(target_state);
    return 0;
}

extern "C" int ibv_destroy_qp(struct ibv_qp* qp) {
    auto& state = fakeVerbs();
    state.destroy_qp_calls.fetch_add(1, std::memory_order_relaxed);
    std::function<void()> hook;
    {
        std::lock_guard<std::mutex> lock(state.hook_mutex);
        hook = state.on_destroy_qp;
    }
    if (hook) hook();

    if (qp) {
        bool owned = false;
        {
            std::lock_guard<std::mutex> lock(state.qp_mutex);
            owned = state.allocated_qps.erase(qp) > 0;
        }
        if (owned) {
            state.live_qps.fetch_sub(1, std::memory_order_relaxed);
            delete qp;
        }
    }
    return 0;
}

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
    ibv_pd fake_pd_{};
    ibv_cq fake_cq_{};
    std::atomic<int> fake_cq_outstanding_{0};

    void SetUp() override {
        transport_ = new RdmaTransport();
        // Intentional leak: ~RdmaTransport dereferences metadata_, which is
        // null until install(). Marking it ignored keeps LSAN under ASAN
        // builds from flagging this one allocation while still catching
        // real leaks elsewhere.
        MC_LSAN_IGNORE_OBJECT(transport_);
        ctx_ = std::make_unique<RdmaContext>(*transport_, "unused");
        RdmaContextTestPeer::bindProtectionDomain(*ctx_, &fake_pd_);
        fake_cq_ = {};
        fake_cq_outstanding_.store(0, std::memory_order_relaxed);
        fake_cq_.cq_context = &fake_cq_outstanding_;
    }

    void TearDown() override {
        if (ctx_) {
            RdmaContextTestPeer::bindProtectionDomain(*ctx_, nullptr);
        }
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

template <typename StoreType>
class EndpointStoreLockSplitTest : public EndpointStoreTest {};

using StoreTypes = ::testing::Types<FIFOEndpointStore, SIEVEEndpointStore>;
TYPED_TEST_SUITE(EndpointStoreLockSplitTest, StoreTypes);

// Verifies that reclaimEndpoint() runs RdmaEndPoint destructors strictly
// outside endpoint_map_lock_. Before the lock-split fix, WriteGuard was
// declared before to_delete so ~RdmaEndPoint() ran while holding the
// non-reentrant write spinlock, blocking concurrent getEndpoint() readers.
TYPED_TEST(EndpointStoreLockSplitTest, ReclaimDestructsEndpointOutsideLock) {
    TypeParam store(/*max_size=*/4);

    std::atomic<bool> deleter_ran{false};
    std::atomic<bool> reader_acquired_lock{false};
    std::mutex pending_mutex;
    std::vector<std::thread> pending_threads;

    {
        auto ep = std::shared_ptr<RdmaEndPoint>(
            new RdmaEndPoint(*this->ctx_), [&](RdmaEndPoint* ptr) {
                deleter_ran.store(true, std::memory_order_release);
                if (probeStoreReadLockUnlocked(store, pending_threads,
                                               pending_mutex)) {
                    reader_acquired_lock.store(true, std::memory_order_release);
                }
                delete ptr;
            });
        ep->set_active(false);
        store.testOnlyInsertWaiting(std::move(ep));
    }

    EXPECT_EQ(store.waitingListSize(), 1u);
    store.reclaimEndpoint();
    for (auto& t : pending_threads) {
        if (t.joinable()) t.join();
    }

    EXPECT_TRUE(deleter_ran.load(std::memory_order_acquire));
    EXPECT_TRUE(reader_acquired_lock.load(std::memory_order_acquire))
        << "reclaimEndpoint() must release endpoint_map_lock_ before "
           "destructing RdmaEndPoint";
    EXPECT_EQ(store.waitingListSize(), 0u);
}

// Locks in the two-phase lifecycle invariant between moving an endpoint into
// waiting_list_ under write lock and calling beginDestroy() outside the lock:
// while active_ == true and status_ != DESTROYING, concurrent reclaimEndpoint()
// must not prematurely reclaim the entry, and getEndpointByPtr() must remain
// able to locate it throughout the draining window.
TYPED_TEST(EndpointStoreLockSplitTest,
           WaitingEndpointBeforeBeginDestroyNotPrematurelyReclaimed) {
    TypeParam store(/*max_size=*/4);
    auto ep = makeActiveEndpoint(*this->ctx_);
    const RdmaEndPoint* raw_ptr = ep.get();

    store.testOnlyInsertWaiting(ep);
    EXPECT_EQ(store.waitingListSize(), 1u);
    EXPECT_EQ(store.getEndpointByPtr(raw_ptr), ep);

    // Concurrent reclaim before out-of-lock beginDestroy() must keep it alive.
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 1u);
    EXPECT_EQ(store.getEndpointByPtr(raw_ptr), ep);

    // Once beginDestroy() transitions status_ to DESTROYING and active_ to
    // false, the entry stays visible in waiting_list_ until reclaimEndpoint().
    ep->beginDestroy();
    EXPECT_EQ(store.getEndpointByPtr(raw_ptr), ep);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(store.getEndpointByPtr(raw_ptr), nullptr);
}

// Verifies O(1) ptr_to_path_ reverse-index accuracy at scale: deleting by raw
// pointer removes the exact entry, populates deleted_peer_nic_path, rejects
// duplicate/stale pointers without dereferencing, and leaves untouched entries
// intact.
TYPED_TEST(EndpointStoreLockSplitTest,
           DeleteEndpointByPtrLargeScaleIndexAccuracy) {
    constexpr size_t kCount = 2000;
    TypeParam store(/*max_size=*/kCount + 16);

    std::vector<RdmaEndPoint*> raw_ptrs;
    raw_ptrs.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
        auto ep = makeActiveEndpoint(*this->ctx_);
        const std::string path = "peer-" + std::to_string(i) + "@mlx5_0";
        raw_ptrs.push_back(ep.get());
        store.testOnlyInsertEndpoint(path, std::move(ep));
    }

    EXPECT_EQ(store.getSize(), kCount);
    for (size_t i = 0; i < kCount; ++i) {
        const auto found = store.getEndpointByPtr(raw_ptrs[i]);
        ASSERT_NE(found, nullptr);
        EXPECT_EQ(found.get(), raw_ptrs[i]);
    }

    // Delete all even-indexed endpoints via raw pointer.
    std::vector<RdmaEndPoint*> deleted_ptrs;
    deleted_ptrs.reserve(kCount / 2);
    for (size_t i = 0; i < kCount; i += 2) {
        std::string deleted_path;
        EXPECT_EQ(0, store.deleteEndpointByPtr(raw_ptrs[i], &deleted_path));
        EXPECT_EQ(deleted_path, "peer-" + std::to_string(i) + "@mlx5_0");
        EXPECT_EQ(nullptr, store.getEndpoint(deleted_path));
        // Still discoverable in waiting_list_ until reclaimEndpoint().
        EXPECT_NE(nullptr, store.getEndpointByPtr(raw_ptrs[i]));

        // Second delete by the same pointer must fail and not clobber out-arg.
        std::string untouched = "unchanged";
        EXPECT_EQ(-1, store.deleteEndpointByPtr(raw_ptrs[i], &untouched));
        EXPECT_EQ(untouched, "unchanged");
        deleted_ptrs.push_back(raw_ptrs[i]);
    }

    EXPECT_EQ(store.getSize(), kCount / 2);
    EXPECT_EQ(store.waitingListSize(), kCount / 2);

    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(store.getSize(), kCount / 2);

    // Deleted pointers are now freed; store must never dereference them.
    for (auto* stale_ptr : deleted_ptrs) {
        EXPECT_EQ(nullptr, store.getEndpointByPtr(stale_ptr));
        EXPECT_EQ(-1, store.deleteEndpointByPtr(stale_ptr));
    }
    // Odd-indexed endpoints must remain intact and retrievable.
    for (size_t i = 1; i < kCount; i += 2) {
        const std::string path = "peer-" + std::to_string(i) + "@mlx5_0";
        const auto by_path = store.getEndpoint(path);
        const auto by_ptr = store.getEndpointByPtr(raw_ptrs[i]);
        ASSERT_NE(by_path, nullptr);
        EXPECT_EQ(by_path, by_ptr);
    }
}

TYPED_TEST(EndpointStoreLockSplitTest,
           DeleteEvictDisconnectAndDestroyLifecycle) {
    TypeParam store(/*max_size=*/8);

    for (size_t i = 0; i < 6; ++i) {
        store.testOnlyInsertEndpoint("peer-" + std::to_string(i) + "@mlx5_0",
                                     makeActiveEndpoint(*this->ctx_));
    }
    EXPECT_EQ(store.getSize(), 6u);

    // Explicit delete by path.
    EXPECT_EQ(0, store.deleteEndpoint("peer-0@mlx5_0"));
    EXPECT_EQ(store.getSize(), 5u);
    EXPECT_EQ(store.waitingListSize(), 1u);

    // Single eviction.
    store.evictEndpoint();
    EXPECT_EQ(store.getSize(), 4u);
    EXPECT_EQ(store.waitingListSize(), 2u);

    // Disconnect remaining active endpoints.
    EXPECT_EQ(0, store.disconnectQPs());
    EXPECT_EQ(store.getSize(), 0u);
    EXPECT_EQ(store.waitingListSize(), 6u);

    // destroyQPs on waiting entries (zero-QP endpoints) succeeds cleanly.
    EXPECT_EQ(0, store.destroyQPs());

    // Reclaim drains all 6 endpoints.
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
}

// Multi-threaded stress test interleaving deleteEndpoint(),
// deleteEndpointByPtr(), getEndpoint(), getEndpointByPtr(), and multiple
// concurrent reclaimEndpoint() callers. Verifies waitingListSize() returns
// strictly to 0 with no data races or deadlocks (tested under ASan and TSan).
TYPED_TEST(EndpointStoreLockSplitTest, ConcurrentDeleteByPtrAndReclaimStress) {
    constexpr size_t kWorkerThreads = 4;
    constexpr size_t kReclaimThreads = 2;
    constexpr size_t kReaderThreads = 2;
    constexpr size_t kItersPerWorker = 300;

    TypeParam store(/*max_size=*/1024);
    std::atomic<bool> workers_done{false};
    std::atomic<size_t> path_mismatch_count{0};

    std::vector<std::thread> workers;
    workers.reserve(kWorkerThreads);
    for (size_t tid = 0; tid < kWorkerThreads; ++tid) {
        workers.emplace_back([&, tid]() {
            for (size_t i = 0; i < kItersPerWorker; ++i) {
                const std::string path = "t" + std::to_string(tid) + "-p" +
                                         std::to_string(i) + "@mlx5_0";
                auto ep = makeActiveEndpoint(*this->ctx_);
                const RdmaEndPoint* raw_ptr = ep.get();
                store.testOnlyInsertEndpoint(path, ep);

                if (i % 2 == 0) {
                    std::string deleted_path;
                    int rc = store.deleteEndpointByPtr(raw_ptr, &deleted_path);
                    if (rc == 0 && deleted_path != path) {
                        path_mismatch_count.fetch_add(
                            1, std::memory_order_relaxed);
                    }
                } else {
                    store.deleteEndpoint(path);
                }
            }
        });
    }

    std::vector<std::thread> reclaimers;
    reclaimers.reserve(kReclaimThreads);
    for (size_t tid = 0; tid < kReclaimThreads; ++tid) {
        reclaimers.emplace_back([&]() {
            while (!workers_done.load(std::memory_order_acquire)) {
                store.reclaimEndpoint();
                std::this_thread::yield();
            }
            store.reclaimEndpoint();
        });
    }

    std::vector<std::thread> readers;
    readers.reserve(kReaderThreads);
    for (size_t tid = 0; tid < kReaderThreads; ++tid) {
        readers.emplace_back([&, tid]() {
            size_t iter = 0;
            while (!workers_done.load(std::memory_order_acquire)) {
                const std::string path =
                    "t" + std::to_string(iter % kWorkerThreads) + "-p" +
                    std::to_string(iter % kItersPerWorker) + "@mlx5_0";
                (void)store.getEndpoint(path);
                (void)store.getSize();
                ++iter;
            }
        });
    }

    for (auto& t : workers) t.join();
    workers_done.store(true, std::memory_order_release);
    for (auto& t : reclaimers) t.join();
    for (auto& t : readers) t.join();

    // Final reclaim ensures any entry whose beginDestroy() finished after the
    // last concurrent reclaim sweep is drained.
    store.reclaimEndpoint();

    EXPECT_EQ(path_mismatch_count.load(std::memory_order_relaxed), 0u);
    EXPECT_EQ(store.getSize(), 0u);
    EXPECT_EQ(store.waitingListSize(), 0u);
}

// Verifies insertEndpoint() ReadGuard fast-path hit and out-of-lock construct()
// (ibv_create_qp must execute without holding endpoint_map_lock_).
TYPED_TEST(EndpointStoreLockSplitTest,
           InsertEndpointFastPathHitAndOutOfLockConstruct) {
    FakeVerbsScope verbs;
    const size_t initial_live_qps =
        fakeVerbs().live_qps.load(std::memory_order_relaxed);
    const size_t qps_per_ep = globalConfig().num_qp_per_ep;

    TypeParam store(/*max_size=*/4);
    std::mutex pending_mutex;
    std::vector<std::thread> pending_threads;
    std::atomic<bool> create_saw_unlocked{true};

    verbs.setOnCreateQp([&]() {
        if (!probeStoreReadLockUnlocked(store, pending_threads,
                                        pending_mutex)) {
            create_saw_unlocked.store(false, std::memory_order_release);
        }
    });

    auto ep1 = store.insertEndpoint("peer-0@mlx5_0", this->ctx_.get(),
                                    &this->fake_cq_);
    verbs.clearHooks();
    for (auto& t : pending_threads) {
        if (t.joinable()) t.join();
    }

    ASSERT_NE(ep1, nullptr);
    EXPECT_TRUE(create_saw_unlocked.load(std::memory_order_acquire))
        << "ibv_create_qp must run outside endpoint_map_lock_";
    EXPECT_EQ(fakeVerbs().create_qp_calls.load(std::memory_order_relaxed),
              qps_per_ep);
    EXPECT_EQ(ep1->peerNicPath(), "peer-0@mlx5_0");
    EXPECT_EQ(store.getSize(), 1u);
    EXPECT_EQ(store.getTotalQPNumber(), qps_per_ep);

    // Second insert for the same path hits the ReadGuard fast path without
    // creating any new QPs.
    auto ep2 = store.insertEndpoint("peer-0@mlx5_0", this->ctx_.get(),
                                    &this->fake_cq_);
    EXPECT_EQ(ep2, ep1);
    EXPECT_EQ(fakeVerbs().create_qp_calls.load(std::memory_order_relaxed),
              qps_per_ep);

    ep1.reset();
    ep2.reset();
    EXPECT_EQ(0, store.disconnectQPs());
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(fakeVerbs().live_qps.load(std::memory_order_relaxed),
              initial_live_qps);
}

// Verifies concurrent insertEndpoint() race for the same peer_nic_path:
// both threads construct outside endpoint_map_lock_, both receive the single
// winning endpoint, and the losing endpoint's destructor (ibv_destroy_qp) runs
// strictly outside endpoint_map_lock_.
TYPED_TEST(EndpointStoreLockSplitTest,
           InsertEndpointConcurrentRaceDestroysLoserOutsideLock) {
    FakeVerbsScope verbs;
    const size_t initial_live_qps =
        fakeVerbs().live_qps.load(std::memory_order_relaxed);
    const size_t qps_per_ep = globalConfig().num_qp_per_ep;

    TypeParam store(/*max_size=*/4);
    std::mutex barrier_mutex;
    std::condition_variable barrier_cv;
    size_t arrived = 0;

    std::mutex pending_mutex;
    std::vector<std::thread> pending_threads;
    std::atomic<bool> destroy_saw_unlocked{true};

    // Synchronize the two racing threads inside ibv_create_qp (on the first QP
    // of each thread) so both construct endpoints concurrently outside the
    // lock before racing to acquire WriteGuard.
    verbs.setOnCreateQp([&]() {
        thread_local bool barrier_done_for_call = false;
        if (barrier_done_for_call) return;
        barrier_done_for_call = true;
        std::unique_lock<std::mutex> lock(barrier_mutex);
        ++arrived;
        if (arrived >= 2) {
            barrier_cv.notify_all();
        } else {
            barrier_cv.wait_for(lock, std::chrono::seconds(5),
                                [&]() { return arrived >= 2; });
        }
    });
    verbs.setOnDestroyQp([&]() {
        if (!probeStoreReadLockUnlocked(store, pending_threads,
                                        pending_mutex)) {
            destroy_saw_unlocked.store(false, std::memory_order_release);
        }
    });

    std::shared_ptr<RdmaEndPoint> result_a;
    std::shared_ptr<RdmaEndPoint> result_b;
    std::thread thread_a([&]() {
        result_a = store.insertEndpoint("race@mlx5_0", this->ctx_.get(),
                                        &this->fake_cq_);
    });
    std::thread thread_b([&]() {
        result_b = store.insertEndpoint("race@mlx5_0", this->ctx_.get(),
                                        &this->fake_cq_);
    });
    thread_a.join();
    thread_b.join();
    verbs.clearHooks();
    for (auto& t : pending_threads) {
        if (t.joinable()) t.join();
    }

    ASSERT_NE(result_a, nullptr);
    EXPECT_EQ(result_a, result_b);
    EXPECT_EQ(store.getSize(), 1u);
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_TRUE(destroy_saw_unlocked.load(std::memory_order_acquire))
        << "Losing endpoint destructor / ibv_destroy_qp must run outside "
           "endpoint_map_lock_";
    EXPECT_EQ(fakeVerbs().create_qp_calls.load(std::memory_order_relaxed),
              2 * qps_per_ep);
    EXPECT_EQ(fakeVerbs().destroy_qp_calls.load(std::memory_order_relaxed),
              qps_per_ep);
    EXPECT_EQ(fakeVerbs().live_qps.load(std::memory_order_relaxed),
              initial_live_qps + qps_per_ep);

    result_a.reset();
    result_b.reset();
    EXPECT_EQ(0, store.disconnectQPs());
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(fakeVerbs().live_qps.load(std::memory_order_relaxed),
              initial_live_qps);
}

// Verifies capacity eviction inside insertEndpoint() invokes beginDestroy()
// (ibv_modify_qp(IBV_QPS_ERR)) outside endpoint_map_lock_, and subsequent
// reclaimEndpoint() invokes finishDestroy() (ibv_destroy_qp) outside
// endpoint_map_lock_.
TYPED_TEST(EndpointStoreLockSplitTest,
           InsertEndpointEvictionAndReclaimRunVerbsOutsideLock) {
    FakeVerbsScope verbs;
    const size_t initial_live_qps =
        fakeVerbs().live_qps.load(std::memory_order_relaxed);
    const size_t qps_per_ep = globalConfig().num_qp_per_ep;

    TypeParam store(/*max_size=*/2);
    auto ep0 = store.insertEndpoint("peer-0@mlx5_0", this->ctx_.get(),
                                    &this->fake_cq_);
    auto ep1 = store.insertEndpoint("peer-1@mlx5_0", this->ctx_.get(),
                                    &this->fake_cq_);
    ASSERT_NE(ep0, nullptr);
    ASSERT_NE(ep1, nullptr);
    // Mark connected so beginDestroy() transitions QPs via ibv_modify_qp(ERR).
    RdmaEndPointTestPeer::setHasConnected(*ep0, true);
    RdmaEndPointTestPeer::setHasConnected(*ep1, true);
    ep0.reset();
    ep1.reset();

    std::mutex pending_mutex;
    std::vector<std::thread> pending_threads;
    std::atomic<bool> modify_saw_unlocked{true};
    std::atomic<bool> destroy_saw_unlocked{true};

    verbs.setOnModifyQp([&](int target_state) {
        if (target_state == IBV_QPS_ERR &&
            !probeStoreReadLockUnlocked(store, pending_threads,
                                        pending_mutex)) {
            modify_saw_unlocked.store(false, std::memory_order_release);
        }
    });
    verbs.setOnDestroyQp([&]() {
        if (!probeStoreReadLockUnlocked(store, pending_threads,
                                        pending_mutex)) {
            destroy_saw_unlocked.store(false, std::memory_order_release);
        }
    });

    // Inserting a 3rd endpoint evicts one active entry and calls beginDestroy()
    // outside endpoint_map_lock_.
    auto ep2 = store.insertEndpoint("peer-2@mlx5_0", this->ctx_.get(),
                                    &this->fake_cq_);
    ASSERT_NE(ep2, nullptr);
    ep2.reset();

    EXPECT_EQ(store.getSize(), 2u);
    EXPECT_EQ(store.waitingListSize(), 1u);
    EXPECT_EQ(fakeVerbs().modify_qp_err_calls.load(std::memory_order_relaxed),
              qps_per_ep);
    EXPECT_TRUE(modify_saw_unlocked.load(std::memory_order_acquire))
        << "ibv_modify_qp(IBV_QPS_ERR) during eviction must run outside "
           "endpoint_map_lock_";

    // Reclaim destroys the evicted endpoint's QPs outside endpoint_map_lock_.
    store.reclaimEndpoint();
    verbs.clearHooks();
    for (auto& t : pending_threads) {
        if (t.joinable()) t.join();
    }

    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(fakeVerbs().destroy_qp_calls.load(std::memory_order_relaxed),
              qps_per_ep);
    EXPECT_TRUE(destroy_saw_unlocked.load(std::memory_order_acquire))
        << "ibv_destroy_qp during reclaimEndpoint() must run outside "
           "endpoint_map_lock_";
    EXPECT_EQ(store.getTotalQPNumber(), 2 * qps_per_ep);
    EXPECT_EQ(fakeVerbs().live_qps.load(std::memory_order_relaxed),
              initial_live_qps + 2 * qps_per_ep);

    EXPECT_EQ(0, store.disconnectQPs());
    store.reclaimEndpoint();
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(fakeVerbs().live_qps.load(std::memory_order_relaxed),
              initial_live_qps);
}

// Regression test for concurrent getTotalQPNumber() racing with out-of-lock
// reclaimEndpoint() and destroyQPs() on endpoints with non-empty qp_list_.
TYPED_TEST(EndpointStoreLockSplitTest,
           ConcurrentGetTotalQPNumberAndReclaimDestroyStress) {
    FakeVerbsScope verbs;
    const size_t initial_live_qps =
        fakeVerbs().live_qps.load(std::memory_order_relaxed);

    constexpr size_t kWorkerThreads = 3;
    constexpr size_t kItersPerWorker = 150;
    TypeParam store(/*max_size=*/16);
    std::atomic<bool> done{false};

    std::vector<std::thread> workers;
    workers.reserve(kWorkerThreads);
    for (size_t tid = 0; tid < kWorkerThreads; ++tid) {
        workers.emplace_back([&, tid]() {
            for (size_t i = 0; i < kItersPerWorker; ++i) {
                const std::string path = "qp-t" + std::to_string(tid) + "-p" +
                                         std::to_string(i % 24) + "@mlx5_0";
                auto ep = store.insertEndpoint(path, this->ctx_.get(),
                                               &this->fake_cq_);
                if (i % 3 == 0) {
                    store.deleteEndpoint(path);
                }
            }
        });
    }

    std::thread reclaimer([&]() {
        while (!done.load(std::memory_order_acquire)) {
            store.reclaimEndpoint();
            std::this_thread::yield();
        }
        store.reclaimEndpoint();
    });

    std::thread qp_counter([&]() {
        while (!done.load(std::memory_order_acquire)) {
            (void)store.getTotalQPNumber();
            std::this_thread::yield();
        }
    });

    for (auto& t : workers) t.join();
    // Exercise concurrent destroyQPs() alongside getTotalQPNumber() too.
    EXPECT_EQ(0, store.destroyQPs());
    done.store(true, std::memory_order_release);
    reclaimer.join();
    qp_counter.join();

    EXPECT_EQ(0, store.disconnectQPs());
    store.reclaimEndpoint();
    EXPECT_EQ(store.getSize(), 0u);
    EXPECT_EQ(store.waitingListSize(), 0u);
    EXPECT_EQ(store.getTotalQPNumber(), 0u);
    EXPECT_EQ(fakeVerbs().live_qps.load(std::memory_order_relaxed),
              initial_live_qps);
}

}  // namespace
