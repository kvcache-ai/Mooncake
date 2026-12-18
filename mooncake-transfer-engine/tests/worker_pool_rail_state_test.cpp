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

// Rail-state regression tests for issue #3299. A local completion fault
// (mlx5 "local length error" and friends) retires the endpoint and hands the
// slice to another local RNIC, which rebuilds its own endpoint to the same
// peer NIC. Nothing used to bound that teardown/rebuild cycle, so a recurring
// fault turned into a reconnect storm. markRailFailed() now counts those
// faults, and kRailErrorThreshold consecutive ones pause the path.
//
// The rail monitor and local-WC context breaker are plain per-worker-pool
// state, so these tests need no RDMA device: the pool is built over a context
// whose device never opens.

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include <glog/logging.h>

#include "rdma_test_peers.h"
#include "multi_transport.h"
#include "transport/rdma_transport/endpoint_store.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_transport/worker_pool.h"
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
#include "task_congestion_observation.h"
#endif

#if defined(__has_feature)
#define MC_HAS_FEATURE(x) __has_feature(x)
#else
#define MC_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || MC_HAS_FEATURE(address_sanitizer) || \
    MC_HAS_FEATURE(leak_sanitizer)
#include <sanitizer/lsan_interface.h>
#define MC_LSAN_IGNORE_OBJECT(p) __lsan_ignore_object(p)

// Suppress false positives from libnuma.so's process-wide static cache
// allocated in numa_node_to_cpus() which is intentionally retained until exit.
extern "C" __attribute__((weak, visibility("default"))) const char *
__lsan_default_suppressions() {
    return "leak:libnuma.so\n";
}
#else
#define MC_LSAN_IGNORE_OBJECT(p) ((void)(p))
#endif

using namespace mooncake;

#ifdef __linux__
namespace {
std::function<GidRefreshResult()> gid_probe;
std::function<int(ibv_port_state *)> port_state_probe;
}

// Wrap the device probe, leaving the actual WorkerPool recovery path intact.
extern "C" GidRefreshResult
wrapRefreshCurrentGid(RdmaContext *, std::string *, std::string *) asm(
    "__wrap__ZN8mooncake11RdmaContext17refreshCurrentGidEPNSt7__cxx1112basic_"
    "stringIcSt11char_traitsIcESaIcEEES7_");
extern "C" GidRefreshResult wrapRefreshCurrentGid(RdmaContext *, std::string *,
                                                  std::string *) {
    return gid_probe ? gid_probe() : GidRefreshResult::FAILED;
}

extern "C" int
wrapQueryPortState(const RdmaContext *, ibv_port_state *state) asm(
    "__wrap__ZNK8mooncake11RdmaContext14queryPortStateEP14ibv_port_state");
extern "C" int wrapQueryPortState(const RdmaContext *, ibv_port_state *state) {
    return port_state_probe ? port_state_probe(state) : -1;
}
#endif

namespace mooncake {

class WorkerPoolTestPeer {
   public:
    static bool hasAvailableAlternative(WorkerPool &pool,
                                        Transport::Slice *slice,
                                        const std::string &failed_path) {
        return pool.hasAvailablePeerRailAlternative(slice, failed_path);
    }

    static void markRailFailed(WorkerPool &pool, const std::string &path,
                               bool immediate_pause) {
        pool.markRailFailed(path, immediate_pause);
    }

    static bool isRailAvailable(WorkerPool &pool, const std::string &path) {
        return pool.isRailAvailable(path);
    }

    static void processCompletions(WorkerPool &pool, int thread_id,
                                   const ibv_wc *wc_arr, size_t wc_count) {
        pool.processCompletions(thread_id, wc_arr, wc_count);
    }

    static auto railHealth(WorkerPool &pool, const std::string &path) {
        WorkerPool::RailHealthSnapshot health;
        pool.isRailAvailable(path, &health);
        return health;
    }

    static void postQueuedSlice(WorkerPool &pool, const std::string &path,
                                Transport::Slice *slice) {
        pool.collective_slice_queue_[0][path].push_back(slice);
        pool.performPostSend(0);
    }

    static void redispatch(WorkerPool &pool, Transport::Slice *slice) {
        std::vector<Transport::Slice *> slices{slice};
        pool.redispatch(slices, 0);
    }

    static int redispatchReadyToOwner(WorkerPool &pool, Transport::Slice *slice,
                                      const std::string &path) {
        const int owner = pool.postingThreadForPeer(path);
        if (owner < 0) return owner;
        std::vector<Transport::Slice *> slices{slice};
        pool.redispatch(slices, owner, false, false, true);
        return owner;
    }

    static size_t collectiveQueuedForPeer(WorkerPool &pool,
                                          const std::string &path) {
        const int owner = pool.postingThreadForPeer(path);
        if (owner < 0) return 0;
        const auto &queues = pool.collective_slice_queue_[owner];
        const auto it = queues.find(path);
        return it == queues.end() ? 0 : it->second.size();
    }

    static void clearCollectiveForPeer(WorkerPool &pool,
                                       const std::string &path) {
        const int owner = pool.postingThreadForPeer(path);
        if (owner < 0) return;
        pool.collective_slice_queue_[owner].erase(path);
        pool.pending_slice_state_[owner].fetch_and(
            ~WorkerPool::kCollectiveSlicePendingBit, std::memory_order_release);
    }

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    static size_t admitHandedOffSlices(WorkerPool &pool) {
        size_t admitted = 0;
        for (int owner = 0; owner < pool.worker_count_; ++owner) {
            for (auto &entry : pool.worker_slice_queue_[owner]) {
                pool.adaptive_congestion_control_.prepare(entry.second,
                                                          entry.first);
                admitted +=
                    pool.adaptive_congestion_control_.gate(entry.second);
                for (auto *slice : entry.second)
                    pool.adaptive_congestion_control_.releaseUnposted(slice);
            }
            pool.worker_slice_queue_[owner].clear();
        }
        return admitted;
    }
#endif

    // Moves the recorded error timestamp back so the decay window can be
    // exercised without sleeping through it.
    static void ageLastError(WorkerPool &pool, const std::string &path,
                             uint64_t age_ns) {
        std::lock_guard<std::mutex> lock(pool.rail_state_lock_);
        pool.rail_states_[path].last_error_ns -= age_ns;
    }

    // These tests only read and write rail state, so the pool's threads have
    // nothing to do. Left running they busy-poll: the context never opened, so
    // monitorWorker spins on a failing epoll_wait() for the whole suite. Same
    // shutdown as ~WorkerPool, ordered so a worker cannot miss the wakeup and
    // park for its full 1s timeout; the destructor then sees workers_running_
    // already false and does not join twice.
    static void stopWorkers(WorkerPool &pool) {
        if (!pool.workers_running_) return;
        pool.workers_running_.store(false);
        pool.cond_var_.notify_all();
        for (auto &entry : pool.worker_thread_) entry.join();
    }

    static void enqueuePrepared(WorkerPool &pool,
                                const std::vector<Transport::Slice *> &slices) {
        pool.enqueuePreparedSlices(slices, slices.size());
    }

    static uint64_t pendingForPeer(WorkerPool &pool, const std::string &path) {
        const int owner = pool.postingThreadForPeer(path);
        if (owner < 0) return 0;
        return pool.pending_slice_state_[owner].load(std::memory_order_acquire);
    }

    static size_t queuedForPeer(WorkerPool &pool, const std::string &path) {
        const int owner = pool.postingThreadForPeer(path);
        if (owner < 0) return 0;
        std::lock_guard<std::mutex> lock(pool.worker_slice_queue_lock_[owner]);
        return pool.worker_slice_queue_[owner][path].size();
    }

    static uint64_t submittedCount(WorkerPool &pool) {
        return pool.submitted_slice_count_.load(std::memory_order_acquire);
    }

    static bool hasPendingWork(WorkerPool &pool) {
        return pool.hasPendingWork(0);
    }

    static void setPendingSetup(WorkerPool &pool, std::future<int> result) {
        pool.pending_setups_[0]["pending-peer"].result = std::move(result);
    }

    static void setPendingRedispatch(WorkerPool &pool,
                                     std::future<int> result) {
        pool.pending_redispatch_[0][77].result = std::move(result);
    }

    static void clearPendingControlWork(WorkerPool &pool) {
        pool.pending_setups_[0].clear();
        pool.pending_redispatch_[0].clear();
    }

    static int errorThreshold() { return WorkerPool::kRailErrorThreshold; }

    static uint64_t errorWindowNs() { return WorkerPool::kRailErrorWindowNs; }

    static int pausedRailCount(WorkerPool &pool) {
        return pool.paused_rail_count_.load(std::memory_order_acquire);
    }

    static void expirePause(WorkerPool &pool, const std::string &path) {
        std::lock_guard<std::mutex> lock(pool.rail_state_lock_);
        pool.rail_states_[path].pause_until_ns = 1;
    }

    static void setContextActive(WorkerPool &pool, bool active) {
        pool.context_.set_active(active);
    }

    static bool contextActive(WorkerPool &pool) {
        return pool.context_.active();
    }

    static bool markLocalContextFailure(WorkerPool &pool) {
        return pool.markLocalContextFailure();
    }

    static void markContextSuccess(WorkerPool &pool) {
        pool.markContextSuccess();
    }

    static int contextFailureCount(WorkerPool &pool) {
        return pool.context_failure_count_.load(std::memory_order_relaxed);
    }

    static uint64_t breakerReactivateAfter(WorkerPool &pool) {
        std::lock_guard<std::mutex> lock(pool.context_state_lock_);
        return pool.breaker_reactivate_after_ns_;
    }

    static bool tryReactivateContext(WorkerPool &pool, uint64_t now_ns) {
        return pool.tryReactivateContext(now_ns);
    }

    static void setRecoveryActivateAfter(WorkerPool &pool,
                                         uint64_t activate_after_ns) {
        pool.recovery_activate_after_ns_.store(activate_after_ns,
                                               std::memory_order_relaxed);
    }

    static void contextEvent(WorkerPool &pool, ibv_event_type event) {
        pool.processContextEventForTest(event);
    }

    static uint64_t recoveryActivateAfter(WorkerPool &pool) {
        return pool.recovery_activate_after_ns_.load(std::memory_order_relaxed);
    }

    static void recoverContext(WorkerPool &pool) {
        pool.maybeActivateRecoveredContext();
    }

    static void resumePausedContext(WorkerPool &pool) {
        pool.resumePausedContext();
    }

    static int contextFailureThreshold() {
        return WorkerPool::kLocalCompletionFailureThreshold;
    }
};

}  // namespace mooncake

namespace {

constexpr const char *kPeerA = "10.0.0.1@mlx5_bond_0";
constexpr const char *kPeerB = "10.0.0.1@mlx5_bond_1";

class WorkerPoolRailStateTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // The context below is expected to fail to open, and that path is
        // noisy. Silence it so gtest failures stay readable.
        previous_min_log_level_ = FLAGS_minloglevel;
        FLAGS_minloglevel = google::GLOG_FATAL;

        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        transport_ = std::make_unique<RdmaTransport>();
        RdmaTransportTestPeer::bindMetadata(*transport_, metadata_,
                                            "rail-state-test");
        context_ = std::make_unique<RdmaContext>(*transport_, "unused");
        // Always fails, on any host, because no device is named "unused". It
        // still creates the endpoint store, which the monitor tick can touch
        // in the window before it is stopped below.
        context_->construct();
        worker_pool_ = std::make_unique<WorkerPool>(*context_);
        WorkerPoolTestPeer::stopWorkers(*worker_pool_);
    }

    void TearDown() override {
#ifdef __linux__
        gid_probe = {};
        port_state_probe = {};
#endif
        worker_pool_.reset();
        context_.reset();
        transport_.reset();
        FLAGS_minloglevel = previous_min_log_level_;
    }

    void failRail(const std::string &path, bool immediate_pause = false) {
        WorkerPoolTestPeer::markRailFailed(*worker_pool_, path,
                                           immediate_pause);
    }

    bool railAvailable(const std::string &path) {
        return WorkerPoolTestPeer::isRailAvailable(*worker_pool_, path);
    }

    int previous_min_log_level_ = 0;
    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<RdmaTransport> transport_;
    std::unique_ptr<RdmaContext> context_;
    std::unique_ptr<WorkerPool> worker_pool_;
};

TEST_F(WorkerPoolRailStateTest, ZeroKeyIsNotAnAlternativePeerRail) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "sparse-peer";
    desc->protocol = "rdma";
    ASSERT_EQ(desc->topology.parse(R"({"cpu:0":[["nic0"],[]],)"
                                   R"("cpu:1":[["nic1"],[]]})"),
              0);
    for (const auto &name : desc->topology.getHcaList())
        desc->devices.push_back({name, 0, "", ""});
    TransferMetadata::BufferDesc buffer;
    buffer.name = "cpu:0";
    buffer.addr = 0x1000;
    buffer.length = 4096;
    const int first = desc->topology.getDeviceIndex("*", "nic0");
    const int second = desc->topology.getDeviceIndex("*", "nic1");
    buffer.rkey.assign(2, 0);
    buffer.rkey[first] = 11;
    buffer.lkey = buffer.rkey;
    desc->buffers.push_back(buffer);
    // Share ownership with the stored descriptor so the key updates below are
    // visible through the metadata.
    ASSERT_EQ(metadata_->addLocalSegment(
                  77, "sparse-peer",
                  std::shared_ptr<TransferMetadata::SegmentDesc>(desc)),
              0);
    Transport::Slice slice{};
    slice.target_id = 77;
    slice.rdma.dest_addr = 0x1000;
    slice.length = 16;
    const std::string path = desc->internedNicPath(first);
    EXPECT_FALSE(WorkerPoolTestPeer::hasAvailableAlternative(*worker_pool_,
                                                             &slice, path));
    desc->buffers[0].lkey[second] = 22;
    desc->buffers[0].rkey[second] = 22;
    EXPECT_TRUE(WorkerPoolTestPeer::hasAvailableAlternative(*worker_pool_,
                                                            &slice, path));
}

TEST_F(WorkerPoolRailStateTest, UnknownRailIsAvailable) {
    EXPECT_TRUE(railAvailable(kPeerA));
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 0);
}

TEST_F(WorkerPoolRailStateTest, HealthSnapshotUsesExistingPauseAndExpiry) {
    failRail(kPeerA, true);
    const auto health = WorkerPoolTestPeer::railHealth(*worker_pool_, kPeerA);
    EXPECT_TRUE(health.paused);
    EXPECT_GT(health.retry_after_ns, 0u);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);
    WorkerPoolTestPeer::expirePause(*worker_pool_, kPeerA);
    const auto recovered =
        WorkerPoolTestPeer::railHealth(*worker_pool_, kPeerA);
    EXPECT_FALSE(recovered.paused);
    EXPECT_EQ(recovered.retry_after_ns, 0u);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 0);
}

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
class WorkerPoolCongestionHealthTest : public WorkerPoolRailStateTest {
   protected:
    void SetUp() override {
        const char *previous =
            std::getenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE");
        const std::optional<std::string> saved =
            previous ? std::optional<std::string>(previous) : std::nullopt;
        setenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", mode(), 1);
        WorkerPoolRailStateTest::SetUp();
        if (saved)
            setenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", saved->c_str(), 1);
        else
            unsetenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE");
    }
    virtual const char *mode() { return "enforce"; }

    void checkInactiveContext(bool handoff) {
        std::shared_ptr<RdmaContext> alternate;
        std::shared_ptr<WorkerPool> alternate_pool;
        if (handoff) {
            auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
            TransferMetadata::BufferDesc buffer;
            buffer.addr = 0x10000;
            buffer.length = 4096;
            buffer.lkey = {11, 22};
            desc->buffers.push_back(buffer);
            metadata_->addLocalSegment(LOCAL_SEGMENT_ID, "local",
                                       std::move(desc));
            RdmaTransportTestPeer::addContext(
                *transport_, std::shared_ptr<RdmaContext>(
                                 context_.get(), [](RdmaContext *) {}));
            alternate = std::make_shared<RdmaContext>(*transport_, "alternate");
            alternate->construct();
            const char *previous =
                std::getenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE");
            const std::optional<std::string> saved =
                previous ? std::optional<std::string>(previous) : std::nullopt;
            setenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", mode(), 1);
            alternate_pool = std::make_shared<WorkerPool>(*alternate);
            if (saved)
                setenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", saved->c_str(),
                       1);
            else
                unsetenv("MC_ADAPTIVE_CONGESTION_CONTROL_MODE");
            WorkerPoolTestPeer::stopWorkers(*alternate_pool);
            RdmaContextTestPeer::bindWorkerPool(*alternate, alternate_pool);
            RdmaTransportTestPeer::addContext(*transport_, alternate);
            WorkerPoolTestPeer::setContextActive(*alternate_pool, true);
        }
        WorkerPoolTestPeer::setContextActive(*worker_pool_, false);
        std::string local_name = "local";
        MultiTransport transports(metadata_, local_name);
        const auto batch_id = transports.allocateBatchID(1);
        auto &task = Transport::toBatchDesc(batch_id).task_list.emplace_back();
        task.batch_id = batch_id;
        task.slice_count = 1;
        auto *slice = new Transport::Slice{};
        task.slice_list.push_back(slice);
        slice->task = &task;
        slice->source_addr = reinterpret_cast<void *>(0x10000);
        slice->peer_nic_path = kPeerA;
        slice->length = 64;
        slice->rdma.max_retry_cnt = handoff ? 2 : 0;
        WorkerPoolTestPeer::postQueuedSlice(*worker_pool_, kPeerA, slice);
        EXPECT_EQ(task.failed_slice_count, handoff ? 0u : 1u);
        if (handoff) {
            EXPECT_EQ(slice->rdma.source_lkey, 22u);
        }
        TaskCongestionState state;
        TaskCongestionDetail detail;
        ASSERT_TRUE(transports.getTaskCongestionState(batch_id, 0, state).ok());
        ASSERT_TRUE(
            transports.getTaskCongestionDetail(batch_id, 0, detail).ok());
        if (std::string(mode()) == "off") {
            EXPECT_EQ(task.congestion_observation, nullptr);
            EXPECT_EQ(state, TaskCongestionState::kUnknown);
        } else {
            EXPECT_EQ(state, TaskCongestionState::kLongUnavailable);
            EXPECT_EQ(detail.state, state);
            ASSERT_TRUE(detail.failure_scope.observed);
            EXPECT_EQ(detail.failure_scope.value,
                      TaskCongestionFailureScope::kDevice);
            ASSERT_TRUE(detail.affected_path.observed);
            EXPECT_EQ(detail.affected_path.value, context_->nicPath());
            EXPECT_NE(detail.affected_path.value, kPeerA);
            ASSERT_TRUE(detail.reason.observed);
            EXPECT_EQ(detail.reason.value, TaskCongestionReason::kNoUsablePath);
            EXPECT_FALSE(detail.retry_after_ns.observed);
        }
        EXPECT_TRUE(railAvailable(kPeerA));
        EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 0);
        EXPECT_EQ(slice->peerNicPath(), kPeerA);
        if (handoff) {
            EXPECT_EQ(WorkerPoolTestPeer::admitHandedOffSlices(*alternate_pool),
                      1u);
            ASSERT_TRUE(
                transports.getTaskCongestionState(batch_id, 0, state).ok());
            ASSERT_TRUE(
                transports.getTaskCongestionDetail(batch_id, 0, detail).ok());
            if (std::string(mode()) != "off") {
                EXPECT_EQ(state, TaskCongestionState::kNormal);
                EXPECT_TRUE(detail.resolved);
                EXPECT_EQ(detail.affected_path.value, context_->nicPath());
            }
            slice->markSuccess();
        }
        EXPECT_TRUE(transports.freeBatchID(batch_id).ok());
    }

    void checkAllRailsUnavailable(bool retry) {
        constexpr uint64_t buffer_addr = 0x10000;
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "10.0.0.1";
        desc->protocol = "rdma";
        desc->devices.push_back({"mlx5_bond_0", 1, "", ""});
        desc->devices.push_back({"mlx5_bond_1", 1, "", ""});
        TransferMetadata::BufferDesc buffer;
        buffer.name = "cpu:0";
        buffer.addr = buffer_addr;
        buffer.length = 4096;
        buffer.rkey = {11, 22};
        desc->buffers.push_back(buffer);
        ASSERT_EQ(desc->topology.parse(
                      R"({"cpu:0": [["mlx5_bond_0", "mlx5_bond_1"], []]})"),
                  0);
        metadata_->addLocalSegment(LOCAL_SEGMENT_ID, "10.0.0.1",
                                   std::move(desc));
        WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
        failRail(kPeerA, true);
        failRail(kPeerB, true);

        std::string local_name = "local";
        MultiTransport transports(metadata_, local_name);
        const auto batch_id = transports.allocateBatchID(1);
        auto &task = Transport::toBatchDesc(batch_id).task_list.emplace_back();
        task.batch_id = batch_id;
        task.slice_count = 1;
        auto *slice = new Transport::Slice{};
        task.slice_list.push_back(slice);
        slice->task = &task;
        slice->target_id = LOCAL_SEGMENT_ID;
        slice->rdma.dest_addr = buffer_addr;
        slice->rdma.max_retry_cnt = 2;
        slice->rdma.retry_cnt = retry ? 1 : 0;
        slice->length = 64;
        if (retry)
            WorkerPoolTestPeer::redispatch(*worker_pool_, slice);
        else
            ASSERT_EQ(worker_pool_->submitPostSend({slice}), 0);

        EXPECT_EQ(slice->status, Transport::Slice::FAILED);
        EXPECT_EQ(task.failed_slice_count, 1u);
        EXPECT_TRUE(slice->rdma.dest_rkey == 11 || slice->rdma.dest_rkey == 22);
        TaskCongestionState state;
        TaskCongestionDetail detail;
        ASSERT_TRUE(transports.getTaskCongestionState(batch_id, 0, state).ok());
        ASSERT_TRUE(
            transports.getTaskCongestionDetail(batch_id, 0, detail).ok());
        if (std::string(mode()) == "off") {
            EXPECT_EQ(task.congestion_observation, nullptr);
            EXPECT_EQ(state, TaskCongestionState::kUnknown);
            EXPECT_EQ(detail.state, TaskCongestionState::kUnknown);
        } else {
            EXPECT_EQ(state, TaskCongestionState::kLongUnavailable);
            EXPECT_EQ(detail.state, TaskCongestionState::kLongUnavailable);
            EXPECT_TRUE(detail.reason.observed);
            EXPECT_EQ(detail.reason.value, TaskCongestionReason::kNoUsablePath);
            EXPECT_TRUE(detail.failure_scope.observed);
            EXPECT_EQ(detail.failure_scope.value,
                      TaskCongestionFailureScope::kRoute);
            EXPECT_TRUE(detail.affected_path.observed);
            EXPECT_TRUE(detail.affected_path.value == kPeerA ||
                        detail.affected_path.value == kPeerB);
            EXPECT_FALSE(detail.retry_after_ns.observed);
            EXPECT_FALSE(detail.resolved);
            EXPECT_TRUE(detail.controller_mode.observed);
            EXPECT_EQ(detail.controller_mode.value,
                      std::string(mode()) == "observe"
                          ? TaskCongestionControllerMode::kObserve
                          : TaskCongestionControllerMode::kEnforce);
        }
        EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
        EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);
        EXPECT_TRUE(transports.freeBatchID(batch_id).ok());
    }
};

TEST_F(WorkerPoolCongestionHealthTest, AllRailsUnavailableAtSubmission) {
    checkAllRailsUnavailable(false);
}

TEST_F(WorkerPoolCongestionHealthTest, AllRailsUnavailableAtRedispatch) {
    checkAllRailsUnavailable(true);
}

TEST_F(WorkerPoolCongestionHealthTest, PostingPausedRailPublishesLegacyHealth) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    failRail(kPeerA, true);
    Transport::TransferTask task;
    task.slice_count = 1;
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 64;
    slice.rdma.max_retry_cnt = 0;
    WorkerPoolTestPeer::postQueuedSlice(*worker_pool_, kPeerA, &slice);
    ASSERT_NE(task.congestion_observation, nullptr);
    const auto detail = task.congestion_observation->detail();
    EXPECT_EQ(detail.state, TaskCongestionState::kLongUnavailable);
    EXPECT_EQ(detail.reason.value, TaskCongestionReason::kPathQuarantined);
    EXPECT_EQ(detail.failure_scope.value, TaskCongestionFailureScope::kRoute);
    EXPECT_EQ(detail.affected_path.value, kPeerA);
    ASSERT_TRUE(detail.retry_after_ns.observed);
    EXPECT_GT(detail.retry_after_ns.value, 0u);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);
}

TEST_F(WorkerPoolCongestionHealthTest, InactiveContextPublishesDeviceHealth) {
    checkInactiveContext(false);
}

TEST_F(WorkerPoolCongestionHealthTest, InactiveContextHandoffKeepsPeerHealthy) {
    checkInactiveContext(true);
}

class WorkerPoolCongestionOffHealthTest
    : public WorkerPoolCongestionHealthTest {
   protected:
    const char *mode() override { return "off"; }
};

TEST_F(WorkerPoolCongestionOffHealthTest, AllRailsUnavailableAtSubmission) {
    checkAllRailsUnavailable(false);
}

TEST_F(WorkerPoolCongestionOffHealthTest, AllRailsUnavailableAtRedispatch) {
    checkAllRailsUnavailable(true);
}

TEST_F(WorkerPoolCongestionOffHealthTest, InactiveContextPublishesNoHealth) {
    checkInactiveContext(false);
    checkInactiveContext(true);
}

class WorkerPoolCongestionObserveHealthTest
    : public WorkerPoolCongestionHealthTest {
   protected:
    const char *mode() override { return "observe"; }
};

TEST_F(WorkerPoolCongestionObserveHealthTest, AllRailsUnavailableAtSubmission) {
    checkAllRailsUnavailable(false);
}

TEST_F(WorkerPoolCongestionObserveHealthTest, AllRailsUnavailableAtRedispatch) {
    checkAllRailsUnavailable(true);
}

TEST_F(WorkerPoolCongestionObserveHealthTest,
       InactiveContextPublishesDeviceHealth) {
    checkInactiveContext(false);
    checkInactiveContext(true);
}

TEST_F(WorkerPoolCongestionOffHealthTest,
       PostingPausedRailAllocatesNoObservation) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    failRail(kPeerA, true);
    Transport::TransferTask task;
    task.slice_count = 1;
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 64;
    slice.rdma.max_retry_cnt = 0;
    WorkerPoolTestPeer::postQueuedSlice(*worker_pool_, kPeerA, &slice);
    EXPECT_EQ(task.congestion_observation, nullptr);
    EXPECT_EQ(slice.status, Transport::Slice::FAILED);
}
#endif

TEST_F(WorkerPoolRailStateTest, BatchedEnqueuePublishesPerWorkerPendingState) {
    Transport::Slice first{}, second{}, third{};
    first.peer_nic_path = kPeerA;
    second.peer_nic_path = kPeerB;
    third.peer_nic_path = kPeerA;

    WorkerPoolTestPeer::enqueuePrepared(*worker_pool_,
                                        {&first, &second, &third});

    EXPECT_EQ(WorkerPoolTestPeer::queuedForPeer(*worker_pool_, kPeerA), 2);
    EXPECT_EQ(WorkerPoolTestPeer::queuedForPeer(*worker_pool_, kPeerB), 1);
    EXPECT_EQ(WorkerPoolTestPeer::submittedCount(*worker_pool_), 3);
    const auto pending_a =
        WorkerPoolTestPeer::pendingForPeer(*worker_pool_, kPeerA);
    const auto pending_b =
        WorkerPoolTestPeer::pendingForPeer(*worker_pool_, kPeerB);
    // Both peer paths may hash to the same worker. The queued-count bits
    // describe that worker's complete cross-thread queue in either case.
    EXPECT_GE(pending_a, 2 * 2);
    EXPECT_GE(pending_b, 1 * 2);
    EXPECT_EQ(pending_a & 1, 0);
    EXPECT_EQ(pending_b & 1, 0);
}

TEST_F(WorkerPoolRailStateTest, PendingControlWorkPreventsIdleWithoutSlices) {
    EXPECT_FALSE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));

    std::promise<int> setup;
    WorkerPoolTestPeer::setPendingSetup(*worker_pool_, setup.get_future());
    EXPECT_TRUE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));
    setup.set_value(0);
    // Ready results still need a worker pass to consume them.
    EXPECT_TRUE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));
    WorkerPoolTestPeer::clearPendingControlWork(*worker_pool_);
    EXPECT_FALSE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));

    std::promise<int> redispatch;
    WorkerPoolTestPeer::setPendingRedispatch(*worker_pool_,
                                             redispatch.get_future());
    EXPECT_TRUE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));
    redispatch.set_value(0);
    EXPECT_TRUE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));
    WorkerPoolTestPeer::clearPendingControlWork(*worker_pool_);
    EXPECT_FALSE(WorkerPoolTestPeer::hasPendingWork(*worker_pool_));
}

TEST_F(WorkerPoolRailStateTest,
       LocalRedispatchPublishesCollectivePendingState) {
    constexpr SegmentID kTargetId = 88;
    constexpr uint64_t kBufferAddr = 0x20000;
    constexpr const char *kPendingPeer = "pending-peer";
    constexpr const char *kPendingPeerPath = "pending-peer@mlx5_bond_0";
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = kPendingPeer;
    desc->protocol = "rdma";
    desc->devices.push_back({"mlx5_bond_0", 1, "", ""});
    TransferMetadata::BufferDesc buffer;
    buffer.name = "cpu:0";
    buffer.addr = kBufferAddr;
    buffer.length = 4096;
    buffer.rkey = {11};
    desc->buffers.push_back(buffer);
    ASSERT_EQ(desc->topology.parse(R"({"cpu:0": [["mlx5_bond_0"], []]})"), 0);
    ASSERT_EQ(
        metadata_->addLocalSegment(kTargetId, kPendingPeer, std::move(desc)),
        0);
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);

    Transport::Slice slice{};
    slice.target_id = kTargetId;
    slice.rdma.dest_addr = kBufferAddr;
    slice.rdma.max_retry_cnt = 2;
    slice.length = 64;

    ASSERT_GE(WorkerPoolTestPeer::redispatchReadyToOwner(*worker_pool_, &slice,
                                                         kPendingPeerPath),
              0);
    EXPECT_EQ(WorkerPoolTestPeer::collectiveQueuedForPeer(*worker_pool_,
                                                          kPendingPeerPath),
              1u);
    EXPECT_EQ(
        WorkerPoolTestPeer::pendingForPeer(*worker_pool_, kPendingPeerPath) & 1,
        1u);
    WorkerPoolTestPeer::clearCollectiveForPeer(*worker_pool_, kPendingPeerPath);
}

TEST_F(WorkerPoolRailStateTest, FailuresBelowThresholdDoNotPauseCount) {
    for (int i = 0; i < WorkerPoolTestPeer::errorThreshold() - 1; ++i)
        failRail(kPeerA);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 0);
    EXPECT_TRUE(railAvailable(kPeerA));
}

TEST_F(WorkerPoolRailStateTest, PauseIncrementsCountOnce) {
    for (int i = 0; i < WorkerPoolTestPeer::errorThreshold(); ++i)
        failRail(kPeerA);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);
    EXPECT_FALSE(railAvailable(kPeerA));

    failRail(kPeerA, /*immediate_pause=*/true);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);
}

TEST_F(WorkerPoolRailStateTest, IndependentPausesIncrementCount) {
    failRail(kPeerA, /*immediate_pause=*/true);
    failRail(kPeerB, /*immediate_pause=*/true);
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 2);
    EXPECT_FALSE(railAvailable(kPeerA));
    EXPECT_FALSE(railAvailable(kPeerB));
}

TEST_F(WorkerPoolRailStateTest, ExpiredPauseDecrementsCount) {
    failRail(kPeerA, /*immediate_pause=*/true);
    ASSERT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);
    WorkerPoolTestPeer::expirePause(*worker_pool_, kPeerA);
    EXPECT_TRUE(railAvailable(kPeerA));
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 0);
    EXPECT_TRUE(railAvailable(kPeerB));
}

TEST_F(WorkerPoolRailStateTest, ExpiredPauseClearsCountOnOtherRailCheck) {
    failRail(kPeerA, /*immediate_pause=*/true);
    failRail(kPeerB, /*immediate_pause=*/true);
    ASSERT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 2);
    WorkerPoolTestPeer::expirePause(*worker_pool_, kPeerA);
    EXPECT_FALSE(railAvailable(kPeerB));
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);
    EXPECT_TRUE(railAvailable(kPeerA));
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 1);

    WorkerPoolTestPeer::expirePause(*worker_pool_, kPeerB);
    constexpr const char *kPeerC = "10.0.0.1@mlx5_bond_2";
    EXPECT_TRUE(railAvailable(kPeerC));
    EXPECT_EQ(WorkerPoolTestPeer::pausedRailCount(*worker_pool_), 0);
    EXPECT_TRUE(railAvailable(kPeerB));
}

// A single local fault must stay free: the endpoint is rebuilt and the slice
// retried, exactly as before.
TEST_F(WorkerPoolRailStateTest, FailuresBelowThresholdDoNotPauseRail) {
    for (int i = 0; i < WorkerPoolTestPeer::errorThreshold() - 1; ++i) {
        failRail(kPeerA);
        EXPECT_TRUE(railAvailable(kPeerA))
            << "paused after " << (i + 1) << " error(s)";
    }
}

// The regression: without this, a recurring local fault re-handshakes the same
// peer NIC forever because nothing on the local path ever pauses it.
TEST_F(WorkerPoolRailStateTest, RepeatedFailuresPauseRail) {
    for (int i = 0; i < WorkerPoolTestPeer::errorThreshold(); ++i)
        failRail(kPeerA);

    EXPECT_FALSE(railAvailable(kPeerA));
}

// Remote-path handling is unchanged: one error with immediate_pause set still
// pauses the rail right away.
TEST_F(WorkerPoolRailStateTest, ImmediatePauseStillPausesOnFirstError) {
    failRail(kPeerA, /*immediate_pause=*/true);

    EXPECT_FALSE(railAvailable(kPeerA));
}

// Errors spread further apart than the window are not consecutive, so a
// healthy rail cannot accumulate its way to a pause over a long process life.
TEST_F(WorkerPoolRailStateTest, StaleErrorsDoNotAccumulate) {
    const int threshold = WorkerPoolTestPeer::errorThreshold();
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < threshold - 1; ++i) failRail(kPeerA);
        ASSERT_TRUE(railAvailable(kPeerA));
        WorkerPoolTestPeer::ageLastError(
            *worker_pool_, kPeerA, WorkerPoolTestPeer::errorWindowNs() + 1);
    }

    for (int i = 0; i < threshold - 1; ++i) failRail(kPeerA);
    EXPECT_TRUE(railAvailable(kPeerA));
}

// Pausing one peer RNIC must not take the peer's other RNIC with it, otherwise
// a single bad path would strand every transfer to that server.
TEST_F(WorkerPoolRailStateTest, RailsArePausedIndependently) {
    for (int i = 0; i < WorkerPoolTestPeer::errorThreshold(); ++i)
        failRail(kPeerA);

    EXPECT_FALSE(railAvailable(kPeerA));
    EXPECT_TRUE(railAvailable(kPeerB));
}

// Exercise the submit path that used to mistake one peer's unavailable rails
// for a local RNIC failure, not just the rail-pausing helper.
TEST_F(WorkerPoolRailStateTest,
       AllRailsUnavailableSubmitsDoNotDeactivateContext) {
    constexpr SegmentID target_id = 3559;
    constexpr uint64_t buffer_addr = 0x10000;
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "10.0.0.1";
    desc->protocol = "rdma";
    desc->devices.push_back({"mlx5_bond_0", 1, "", ""});
    desc->devices.push_back({"mlx5_bond_1", 1, "", ""});
    TransferMetadata::BufferDesc buffer;
    buffer.name = "cpu:0";
    buffer.addr = buffer_addr;
    buffer.length = 4096;
    buffer.rkey = {11, 22};
    desc->buffers.push_back(buffer);
    ASSERT_EQ(desc->topology.parse(
                  R"({"cpu:0": [["mlx5_bond_0", "mlx5_bond_1"], []]})"),
              0);
    metadata_->addLocalSegment(target_id, "10.0.0.1", std::move(desc));
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    Transport::TransferTask task;
    task.batch_id = transport_->allocateBatchID(1);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i) {
        failRail(kPeerA, /*immediate_pause=*/true);
        failRail(kPeerB, /*immediate_pause=*/true);
        Transport::Slice slice{};
        slice.task = &task;
        slice.target_id = target_id;
        slice.rdma.dest_addr = buffer_addr;
        slice.length = 64;
        ASSERT_EQ(worker_pool_->submitPostSend({&slice}), 0);
        EXPECT_EQ(slice.status, Transport::Slice::FAILED);
        // Device selection succeeded, so the failure was unavailable rails.
        EXPECT_TRUE(slice.rdma.dest_rkey == 11 || slice.rdma.dest_rkey == 22);
        EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);
        EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    }
    EXPECT_EQ(task.failed_slice_count,
              WorkerPoolTestPeer::contextFailureThreshold());
    EXPECT_TRUE(transport_->freeBatchID(task.batch_id).ok());

    EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);
}

TEST_F(WorkerPoolRailStateTest, LocalFailuresTripContextAtThreshold) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    const int threshold = WorkerPoolTestPeer::contextFailureThreshold();
    for (int i = 0; i < threshold - 1; ++i) {
        EXPECT_FALSE(
            WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));
        EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    }

    EXPECT_TRUE(WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_NE(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
}

TEST_F(WorkerPoolRailStateTest, SuccessResetsLocalFailureStreak) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    const int threshold = WorkerPoolTestPeer::contextFailureThreshold();
    for (int i = 0; i < threshold - 1; ++i)
        ASSERT_FALSE(
            WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));

    WorkerPoolTestPeer::markContextSuccess(*worker_pool_);
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);

    for (int i = 0; i < threshold - 1; ++i)
        EXPECT_FALSE(
            WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));
    EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
}

TEST_F(WorkerPoolRailStateTest, BreakerReactivatesAtDeadline) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i)
        WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_);
    const uint64_t deadline =
        WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_);
    ASSERT_NE(deadline, 0u);

    EXPECT_FALSE(
        WorkerPoolTestPeer::tryReactivateContext(*worker_pool_, deadline - 1));
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_TRUE(
        WorkerPoolTestPeer::tryReactivateContext(*worker_pool_, deadline));
    EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);
    EXPECT_EQ(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
}

TEST_F(WorkerPoolRailStateTest, GidRecoveryBlocksBreakerDeadline) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i)
        WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_);
    const uint64_t deadline =
        WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_);
    ASSERT_NE(deadline, 0u);

    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 1);
    EXPECT_FALSE(
        WorkerPoolTestPeer::tryReactivateContext(*worker_pool_, deadline));
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));

    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 0);
    EXPECT_TRUE(
        WorkerPoolTestPeer::tryReactivateContext(*worker_pool_, deadline));
}

TEST_F(WorkerPoolRailStateTest, FatalEventOwnershipCancelsBreakerDeadline) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i)
        WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_);
    ASSERT_NE(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);

    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_DEVICE_FATAL);
    EXPECT_EQ(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);
    EXPECT_FALSE(WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));
    EXPECT_EQ(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
    EXPECT_FALSE(
        WorkerPoolTestPeer::tryReactivateContext(*worker_pool_, UINT64_MAX));
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
}

TEST_F(WorkerPoolRailStateTest,
       RedundantPortActivePreservesLocalFailureStreak) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold() - 1; ++i)
        WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_);

    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_PORT_ACTIVE);
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 31);
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    EXPECT_TRUE(WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));
    WorkerPoolTestPeer::recoverContext(*worker_pool_);
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_NE(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
}

#ifdef __linux__
TEST_F(WorkerPoolRailStateTest, GidProbeOwnsRecoveryThroughoutIoAndRetry) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i)
        WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_);

    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_PORT_ACTIVE);
    EXPECT_EQ(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 32);
    EXPECT_NE(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    int probe_count = 0;
    gid_probe = [&] {
        ++probe_count;
        EXPECT_NE(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
        EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
        // A poller can still deliver late CQEs while the monitor probes.
        for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i)
            EXPECT_FALSE(
                WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_));
        EXPECT_EQ(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_),
                  0u);
        EXPECT_FALSE(WorkerPoolTestPeer::tryReactivateContext(*worker_pool_,
                                                              UINT64_MAX));
        return probe_count == 1 ? GidRefreshResult::FAILED
                                : GidRefreshResult::UNCHANGED;
    };

    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 1);
    WorkerPoolTestPeer::recoverContext(*worker_pool_);
    EXPECT_EQ(probe_count, 1);
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_NE(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);

    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 1);
    WorkerPoolTestPeer::recoverContext(*worker_pool_);
    EXPECT_EQ(probe_count, 2);
    EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::contextFailureCount(*worker_pool_), 0);
}

TEST_F(WorkerPoolRailStateTest, UnchangedDefaultDoesNotDisconnectAllPeers) {
    class RecordingStore : public FIFOEndpointStore {
       public:
        RecordingStore() : FIFOEndpointStore(8) {}
        int disconnectQPs() override {
            ++disconnects;
            return 0;
        }
        int disconnects = 0;
    };
    auto store = std::make_shared<RecordingStore>();
    RdmaContextTestPeer::bindEndpointStore(*context_, store);
    RdmaContextTestPeer::seedAutoGidState(*context_, nullptr, 1, 0, {}, 0);
    gid_probe = [] { return GidRefreshResult::UNCHANGED; };
    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_GID_CHANGE);
    EXPECT_EQ(store->disconnects, 0);
    WorkerPoolTestPeer::setContextActive(*worker_pool_, false);
    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 1);
    WorkerPoolTestPeer::recoverContext(*worker_pool_);
    EXPECT_EQ(store->disconnects, 0);
    // A real default-GID change still rebuilds every endpoint.
    gid_probe = [] { return GidRefreshResult::CHANGED; };
    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_GID_CHANGE);
    EXPECT_EQ(store->disconnects, 1);
}

TEST_F(WorkerPoolRailStateTest, FatalEventCancelsPendingGidProbe) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, false);
    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_PORT_ACTIVE);
    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 1);
    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_PORT_ERR);
    gid_probe = [] {
        ADD_FAILURE() << "Fatal event must cancel the pending probe";
        return GidRefreshResult::UNCHANGED;
    };
    WorkerPoolTestPeer::recoverContext(*worker_pool_);
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    EXPECT_FALSE(
        WorkerPoolTestPeer::tryReactivateContext(*worker_pool_, UINT64_MAX));
}

TEST_F(WorkerPoolRailStateTest,
       PortPollArmsRecoveryWhenPortActiveEventIsMissed) {
    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_PORT_ERR);
    ASSERT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    ASSERT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);

    port_state_probe = [](ibv_port_state *state) {
        *state = IBV_PORT_DOWN;
        return 0;
    };
    WorkerPoolTestPeer::resumePausedContext(*worker_pool_);
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);

    port_state_probe = [](ibv_port_state *state) {
        *state = IBV_PORT_INIT;
        return 0;
    };
    WorkerPoolTestPeer::resumePausedContext(*worker_pool_);
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);

    port_state_probe = [](ibv_port_state *state) {
        *state = IBV_PORT_ACTIVE;
        return 0;
    };
    WorkerPoolTestPeer::resumePausedContext(*worker_pool_);
    EXPECT_NE(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_))
        << "missed PORT_ACTIVE must reuse the delayed GID probe, not enable "
           "the context immediately";

    gid_probe = [] { return GidRefreshResult::UNCHANGED; };
    WorkerPoolTestPeer::setRecoveryActivateAfter(*worker_pool_, 1);
    WorkerPoolTestPeer::recoverContext(*worker_pool_);
    EXPECT_TRUE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
}

TEST_F(WorkerPoolRailStateTest, PortPollLeavesNonPortErrFatalEventsInactive) {
    port_state_probe = [](ibv_port_state *state) {
        *state = IBV_PORT_ACTIVE;
        return 0;
    };
    const ibv_event_type events[] = {
        IBV_EVENT_DEVICE_FATAL,
        IBV_EVENT_CQ_ERR,
        IBV_EVENT_WQ_FATAL,
        IBV_EVENT_LID_CHANGE,
    };
    for (ibv_event_type event : events) {
        WorkerPoolTestPeer::contextEvent(*worker_pool_, event);
        EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
        EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
        WorkerPoolTestPeer::resumePausedContext(*worker_pool_);
        EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u)
            << ibv_event_type_str(event);
        EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_))
            << ibv_event_type_str(event);
    }
}

TEST_F(WorkerPoolRailStateTest, PortPollDoesNotStealBreakerOwnedPause) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, true);
    for (int i = 0; i < WorkerPoolTestPeer::contextFailureThreshold(); ++i)
        WorkerPoolTestPeer::markLocalContextFailure(*worker_pool_);
    ASSERT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
    ASSERT_NE(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);

    port_state_probe = [](ibv_port_state *state) {
        *state = IBV_PORT_ACTIVE;
        return 0;
    };
    WorkerPoolTestPeer::resumePausedContext(*worker_pool_);
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), 0u);
    EXPECT_NE(WorkerPoolTestPeer::breakerReactivateAfter(*worker_pool_), 0u);
    EXPECT_FALSE(WorkerPoolTestPeer::contextActive(*worker_pool_));
}

TEST_F(WorkerPoolRailStateTest, PortPollLeavesArmedEventRecoveryAlone) {
    WorkerPoolTestPeer::setContextActive(*worker_pool_, false);
    WorkerPoolTestPeer::contextEvent(*worker_pool_, IBV_EVENT_PORT_ACTIVE);
    const uint64_t armed =
        WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_);
    ASSERT_NE(armed, 0u);

    port_state_probe = [](ibv_port_state *state) {
        *state = IBV_PORT_ACTIVE;
        return 0;
    };
    WorkerPoolTestPeer::resumePausedContext(*worker_pool_);
    EXPECT_EQ(WorkerPoolTestPeer::recoveryActivateAfter(*worker_pool_), armed);
}
#endif

TEST_F(WorkerPoolRailStateTest,
       ProcessCompletionsBatchesSingleSliceSuccessAndFallsBack) {
    auto initBatch = [](Transport::BatchDesc &batch, size_t n,
                        bool event_enabled) {
        batch.id = reinterpret_cast<Transport::BatchID>(&batch);
        batch.batch_size = n;
        batch.event_enabled = event_enabled;
        batch.task_list.resize(n);
        for (auto &t : batch.task_list) t.batch_id = batch.id;
    };

    Transport::BatchDesc batch_a{};
    initBatch(batch_a, 3, false);
    Transport::BatchDesc batch_b{};
    initBatch(batch_b, 2, false);
    Transport::BatchDesc batch_event{};
    initBatch(batch_event, 1, true);
    batch_event.pending.store(2, std::memory_order_relaxed);
    Transport::BatchDesc batch_multi{};
    initBatch(batch_multi, 1, false);

    std::vector<std::unique_ptr<Transport::Slice>> slices;
    std::vector<ibv_wc> wcs;
    auto addSlice = [&](Transport::TransferTask &task, size_t slice_count,
                        size_t len) {
        __atomic_store_n(&task.slice_count, slice_count, __ATOMIC_RELEASE);
        auto slice = std::make_unique<Transport::Slice>();
        slice->length = len;
        slice->task = &task;
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(slice.get());
        wc.status = IBV_WC_SUCCESS;
        wcs.push_back(wc);
        slices.push_back(std::move(slice));
    };

    for (size_t i = 0; i < 3; ++i) addSlice(batch_a.task_list[i], 1, 4096);
    for (size_t i = 0; i < 2; ++i) addSlice(batch_b.task_list[i], 1, 8192);
    addSlice(batch_event.task_list[0], 1, 4096);
    // Two-slice task must fall back cleanly to Slice::markSuccess().
    addSlice(batch_multi.task_list[0], 2, 2048);
    addSlice(batch_multi.task_list[0], 2, 2048);

    WorkerPoolTestPeer::processCompletions(*worker_pool_, 0, wcs.data(),
                                           wcs.size());

    EXPECT_EQ(batch_a.finished_task_count.load(std::memory_order_acquire), 3u);
    EXPECT_EQ(
        batch_a.active_completion_callbacks.load(std::memory_order_acquire),
        0u);
    for (const auto &t : batch_a.task_list) {
        EXPECT_EQ(__atomic_load_n(&t.success_slice_count, __ATOMIC_ACQUIRE),
                  1u);
        EXPECT_EQ(__atomic_load_n(&t.transferred_bytes, __ATOMIC_ACQUIRE),
                  4096u);
        EXPECT_TRUE(__atomic_load_n(&t.completion_published, __ATOMIC_ACQUIRE));
    }

    EXPECT_EQ(batch_b.finished_task_count.load(std::memory_order_acquire), 2u);
    EXPECT_EQ(
        batch_b.active_completion_callbacks.load(std::memory_order_acquire),
        0u);
    for (const auto &t : batch_b.task_list) {
        EXPECT_EQ(__atomic_load_n(&t.transferred_bytes, __ATOMIC_ACQUIRE),
                  8192u);
    }

    EXPECT_EQ(batch_event.finished_task_count.load(std::memory_order_acquire),
              1u);
    EXPECT_EQ(
        batch_event.active_completion_callbacks.load(std::memory_order_acquire),
        0u);

    EXPECT_EQ(batch_multi.finished_task_count.load(std::memory_order_acquire),
              1u);
    EXPECT_EQ(__atomic_load_n(&batch_multi.task_list[0].success_slice_count,
                              __ATOMIC_ACQUIRE),
              2u);
    EXPECT_EQ(__atomic_load_n(&batch_multi.task_list[0].transferred_bytes,
                              __ATOMIC_ACQUIRE),
              4096u);
    EXPECT_EQ(
        batch_multi.active_completion_callbacks.load(std::memory_order_acquire),
        0u);
}

}  // namespace
