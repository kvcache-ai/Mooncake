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
#include <dlfcn.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common.h"
#include "config.h"
#include "error.h"
#ifdef WITH_METRICS
#include "rail_metrics.h"
#endif
#include "transfer_engine_impl.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
#include "topology.h"
#include "transport/rdma_transport/endpoint_store.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_endpoint.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_transport/worker_pool.h"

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

namespace {
ibv_context *auto_gid_test_context = nullptr;
}

namespace mooncake {

class RdmaTransportTestPeer {
   public:
    static void bindMetadata(RdmaTransport &transport,
                             std::shared_ptr<TransferMetadata> metadata,
                             const std::string &local_server_name) {
        transport.metadata_ = std::move(metadata);
        transport.local_server_name_ = local_server_name;
        transport.rdma_server_name_ = local_server_name;
    }

    static void bindTopology(RdmaTransport &transport,
                             std::shared_ptr<Topology> topology) {
        transport.local_topology_ = std::move(topology);
    }

    static void addContext(RdmaTransport &transport,
                           std::shared_ptr<RdmaContext> context) {
        transport.context_list_.push_back(std::move(context));
    }

    static int allocateLocalSegmentID(RdmaTransport &transport) {
        return transport.allocateLocalSegmentID();
    }
};

class RdmaContextTestPeer {
   public:
    static void enableAutoRecovery(RdmaContext &context, ibv_context *verbs) {
        auto_gid_test_context = verbs;
        context.context_ = verbs;
        context.port_ = 1;
        context.gid_ = {};
        context.gid_.raw[15] = 1;
        context.gid_index_ = 0;
        context.auto_gid_selection_enabled_ = true;
        context.peer_auto_gid_states_.configure(2, true);
    }
    static void clearAutoRecovery(RdmaContext &context) {
        context.context_ = nullptr;
        auto_gid_test_context = nullptr;
    }

    static void bindCompletionQueue(RdmaContext &context, ibv_cq *cq) {
        context.cq_list_.emplace_back();
        context.cq_list_.back().native = cq;
        cq->cq_context = &context.cq_list_.back().outstanding;
        context.gid_ = {};
        context.gid_index_ = 0;
        context.lid_ = 0;
    }

    static void bindFakeEndpointStore(RdmaContext &context, ibv_cq *cq) {
        bindCompletionQueue(context, cq);
        context.endpoint_store_ = std::make_shared<SIEVEEndpointStore>(8);
        context.transfer_worker_count_ = 1;
        context.endpoint_lifecycle_locks_.clear();
        context.endpoint_lifecycle_locks_.push_back(
            std::make_unique<std::mutex>());
        context.active_.store(true, std::memory_order_release);
    }

    static std::unique_lock<std::mutex> tryLockEndpointLifecycle(
        RdmaContext &context, const std::string &peer_nic_path) {
        const int owner_thread = context.postingThreadForPeer(peer_nic_path);
        if (owner_thread < 0 || static_cast<size_t>(owner_thread) >=
                                    context.endpoint_lifecycle_locks_.size()) {
            return std::unique_lock<std::mutex>();
        }
        return std::unique_lock<std::mutex>(
            *context.endpoint_lifecycle_locks_[owner_thread], std::try_to_lock);
    }

    static void insertEndpointForTest(RdmaContext &context,
                                      const std::string &peer_nic_path,
                                      std::shared_ptr<RdmaEndPoint> endpoint) {
        auto store = std::dynamic_pointer_cast<SIEVEEndpointStore>(
            context.endpoint_store_);
        ASSERT_NE(store, nullptr);
        store->testOnlyInsertEndpoint(peer_nic_path, std::move(endpoint));
    }

    static void clearCompletionQueues(RdmaContext &context) {
        context.cq_list_.clear();
    }

    // Gives the context a protection domain and notification CQ of fake
    // verbs, and a GID, LID and GID index of `address` to tell ends apart.
    static void bindFakeVerbs(RdmaContext &context, ibv_pd *pd,
                              ibv_cq *notify_cq, uint8_t address) {
        context.pd_ = pd;
        context.notify_cq_ = notify_cq;
        context.native_notify_enabled_ = true;
        context.gid_ = {};
        context.gid_.raw[15] = address;
        context.lid_ = address;
        context.gid_index_ = address;
    }

    static void setNativeNotify(RdmaContext &context, bool enabled) {
        context.native_notify_enabled_ = enabled;
    }

    static void dispatch(RdmaContext &context, const ibv_wc &wc,
                         std::vector<TransferMetadata::NotifyDesc> &received) {
        context.dispatchNotificationCompletion(wc, received);
    }

    static std::shared_ptr<WorkerPool> bindWorkerPool(
        RdmaContext &context, std::shared_ptr<WorkerPool> pool) {
        auto previous = std::move(context.worker_pool_);
        context.worker_pool_ = std::move(pool);
        return previous;
    }

    static void clearNativeCompletionQueue(RdmaContext &context, int cq_index) {
        ASSERT_GE(cq_index, 0);
        ASSERT_LT(static_cast<size_t>(cq_index), context.cq_list_.size());
        context.cq_list_[cq_index].native = nullptr;
    }
};

class WorkerPoolTestPeer {
   public:
    static void stopWorkers(WorkerPool &pool) {
        if (!pool.workers_running_.load(std::memory_order_acquire)) return;
        pool.workers_running_.store(false, std::memory_order_release);
        pool.cond_var_.notify_all();
        for (auto &entry : pool.worker_thread_) {
            if (entry.joinable()) entry.join();
        }
    }

    static void queueSlice(WorkerPool &pool, int thread_id,
                           const std::string &peer_nic_path,
                           Transport::Slice *slice) {
        pool.worker_slice_queue_[thread_id][peer_nic_path].push_back(slice);
    }

    static void setPendingSetup(WorkerPool &pool, const std::string &path,
                                std::shared_ptr<RdmaEndPoint> endpoint,
                                std::future<int> result) {
        pool.pending_setups_[0][path] = {
            std::move(endpoint), std::move(result),
            std::chrono::steady_clock::now() + std::chrono::seconds(5)};
    }

    static void performPostSend(WorkerPool &pool, int thread_id) {
        pool.performPostSend(thread_id);
    }

#ifdef WITH_METRICS
    static int performPollCq(WorkerPool &pool) { return pool.performPollCq(0); }
#endif

    static void waitForSetups(WorkerPool &pool) {
        for (auto &owner : pool.pending_setups_)
            for (auto &entry : owner)
                if (entry.second.result.valid()) entry.second.result.wait();
    }

    static void expireSetups(WorkerPool &pool) {
        for (auto &owner : pool.pending_setups_)
            for (auto &entry : owner) entry.second.deadline = {};
    }

    static int railErrors(WorkerPool &pool, const std::string &path) {
        return pool.rail_states_[path].error_count;
    }

    static void retry(WorkerPool &pool, Transport::Slice &slice) {
        std::vector<Transport::Slice *> slices{&slice};
        pool.redispatch(slices, 0);
    }

    static void pollRetries(WorkerPool &pool) {
        pool.performPendingRedispatch(0);
    }

    static void waitForRetries(WorkerPool &pool) {
        for (auto &entry : pool.pending_redispatch_[0])
            if (entry.second.result.valid()) entry.second.result.wait();
    }

    static size_t pendingRetries(WorkerPool &pool) {
        return pool.pending_redispatch_[0].size();
    }

    static void expireRetries(WorkerPool &pool) {
        for (auto &entry : pool.pending_redispatch_[0])
            entry.second.deadline = {};
    }

    static void clearQueuedSlices(WorkerPool &pool) {
        for (auto &queue : pool.collective_slice_queue_) queue.clear();
        for (auto &queue : pool.worker_slice_queue_) queue.clear();
    }

    static size_t pendingSetups(WorkerPool &pool) {
        return pool.pending_setups_[0].size();
    }

    static std::vector<Transport::Slice *> queuedSlices(
        WorkerPool &pool, const std::string &path) {
        const auto &queue = pool.collective_slice_queue_[0];
        auto entry = queue.find(path);
        return entry == queue.end() ? std::vector<Transport::Slice *>{}
                                    : entry->second;
    }

    static uint64_t lastPollTs(const WorkerPool &pool) {
        return pool.last_poll_ts_ns_.load(std::memory_order_acquire);
    }

    static bool waitForPollTs(WorkerPool &pool,
                              std::chrono::milliseconds timeout) {
        if (lastPollTs(pool) != 0) return true;

        std::mutex mutex;
        std::condition_variable cv;
        bool observed = false;
        std::thread waiter([&] {
            uint64_t poll_ts =
                pool.last_poll_ts_ns_.load(std::memory_order_acquire);
            while (poll_ts == 0) {
                pool.last_poll_ts_ns_.wait(poll_ts, std::memory_order_acquire);
                poll_ts = pool.last_poll_ts_ns_.load(std::memory_order_acquire);
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                observed = true;
            }
            cv.notify_one();
        });

        std::unique_lock<std::mutex> lock(mutex);
        const bool ok = cv.wait_for(lock, timeout, [&] { return observed; });
        if (!ok) {
            pool.last_poll_ts_ns_.store(std::numeric_limits<uint64_t>::max(),
                                        std::memory_order_release);
            pool.last_poll_ts_ns_.notify_all();
        }
        lock.unlock();
        waiter.join();
        return ok;
    }
};

class RdmaEndPointTestPeer {
   public:
    class FakePostSend {
       public:
        FakePostSend(RdmaEndPoint &endpoint, WorkerPool &pool,
                     PeerAutoGidSelection selection = {}, size_t qp_count = 1)
            : endpoint_(endpoint) {
            EXPECT_TRUE(endpoint_.qp_list_.empty());
            previous_pool_ = RdmaContextTestPeer::bindWorkerPool(
                endpoint_.context_,
                std::shared_ptr<WorkerPool>(&pool, [](WorkerPool *) {}));
            verbs_.ops.post_send = postSend;
            qp_.context = &verbs_;
            qp_.qp_context = this;
            delete[] endpoint_.wr_depth_list_;
            // The endpoint owns this array and releases it on destruction.
            endpoint_.wr_depth_list_ =
                std::make_unique<std::atomic<int>[]>(qp_count).release();
            endpoint_.qp_list_.assign(qp_count, &qp_);
            endpoint_.posted_fifo_.assign(qp_count, {});
            endpoint_.max_wr_depth_ = 1;
            endpoint_.status_.store(RdmaEndPoint::CONNECTED);
            endpoint_.connected_auto_gid_ = std::move(selection);
            token_ = endpoint_.autoGidCompletionToken();
        }

        FakePostSend(const FakePostSend &) = delete;
        FakePostSend &operator=(const FakePostSend &) = delete;

        ~FakePostSend() {
            endpoint_.context_.untrackPostedSlices(posted, 0, posted.size());
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            for (auto *slice : posted)
                adaptive_congestion_control::complete(
                    slice->rdma_congestion_control_permit,
                    adaptive_congestion_control::OutcomeClass::kDerivedFlush,
                    adaptive_congestion_control::FailureScope::kOperation);
#endif
            for (size_t i = 0; i < endpoint_.qp_list_.size(); ++i)
                endpoint_.cq_outstanding_->fetch_sub(
                    endpoint_.wr_depth_list_[i].exchange(0));
            endpoint_.posted_fifo_.clear();
            endpoint_.qp_list_.clear();
            RdmaContextTestPeer::bindWorkerPool(endpoint_.context_,
                                                std::move(previous_pool_));
        }

        size_t calls = 0;
        Transport::BatchDesc *cancel_on_first = nullptr;
        std::vector<Transport::Slice *> posted;

       private:
        static int postSend(ibv_qp *qp, ibv_send_wr *first, ibv_send_wr **bad) {
            auto &probe = *static_cast<FakePostSend *>(qp->qp_context);
            ++probe.calls;
            if (probe.calls == 1 && probe.cancel_on_first)
                probe.cancel_on_first->markCancelled();
            for (auto *wr = first; wr; wr = wr->next) {
                auto *slice = reinterpret_cast<Transport::Slice *>(wr->wr_id);
                EXPECT_EQ(slice->rdma.endpoint, &probe.endpoint_);
                EXPECT_EQ(slice->rdma.auto_gid_token.endpoint_id,
                          probe.token_.endpoint_id);
                EXPECT_EQ(slice->rdma.auto_gid_token.selection_epoch,
                          probe.token_.selection_epoch);
                EXPECT_EQ(slice->rdma.auto_gid_token.valid, probe.token_.valid);
                EXPECT_EQ(slice->rdma.auto_gid_token.observe_success,
                          probe.token_.observe_success);
                probe.posted.push_back(slice);
            }
            *bad = nullptr;
            return 0;
        }

        RdmaEndPoint &endpoint_;
        std::shared_ptr<WorkerPool> previous_pool_;
        ibv_context verbs_{};
        ibv_qp qp_{};
        Transport::Slice::RdmaCompletionToken token_{};
    };

    static void setStatus(RdmaEndPoint &endpoint, RdmaEndPoint::Status status) {
        endpoint.status_.store(status, std::memory_order_relaxed);
    }

    static void setReadyWaitStartTs(RdmaEndPoint &endpoint, uint64_t start_ts) {
        endpoint.ready_wait_start_ts_.store(start_ts,
                                            std::memory_order_relaxed);
    }

    static void setPeerQpNums(RdmaEndPoint &endpoint,
                              std::vector<uint32_t> peer_qp_nums) {
        endpoint.peer_qp_num_list_ = std::move(peer_qp_nums);
    }

    static int reconstruct(RdmaEndPoint &endpoint) {
        RWSpinlock::WriteGuard guard(endpoint.lock_);
        return endpoint.reconstruct();
    }

    static uint32_t notifyQpNum(RdmaEndPoint &endpoint) {
        return endpoint.notificationQpNum();
    }

    static std::vector<uint32_t> dataQps(RdmaEndPoint &endpoint) {
        RWSpinlock::ReadGuard guard(endpoint.lock_);
        return endpoint.qpNum();
    }

    static bool lockIsFree(RdmaEndPoint &endpoint) {
        if (!endpoint.lock_.tryLock()) return false;
        endpoint.lock_.unlock();
        return true;
    }

    // Runs `body` with lock_ held, as a data submission holds it.
    template <typename Body>
    static auto withLock(RdmaEndPoint &endpoint, Body &&body) {
        RWSpinlock::WriteGuard guard(endpoint.lock_);
        return body();
    }

    // Completes a receive of `message` on the notification QP.
    static std::vector<TransferMetadata::NotifyDesc> receiveNotification(
        RdmaEndPoint &endpoint, const TransferMetadata::NotifyDesc &message) {
        ibv_wc wc{};
        wc.status = IBV_WC_SUCCESS;
        wc.opcode = IBV_WC_RECV;
        {
            std::lock_guard<std::mutex> guard(endpoint.notify_.mutex);
            if (!endpoint.notify_.qp()) return {};
            wc.qp_num = endpoint.notify_.qp()->qp_num;
            wc.byte_len = RdmaEndPoint::encodeNotification(
                endpoint.notify_.res->recv_buffer.get(), message);
        }
        std::vector<TransferMetadata::NotifyDesc> received;
        RdmaContextTestPeer::dispatch(endpoint.context_, wc, received);
        return received;
    }

#ifdef WITH_METRICS
    static void bindRailCounters(RdmaEndPoint &endpoint, RailCounters *rail) {
        endpoint.rail_counters_.store(rail, std::memory_order_relaxed);
    }

    static void seedPostedFifo(RdmaEndPoint &endpoint,
                               std::initializer_list<Transport::Slice *> wrs) {
        endpoint.posted_fifo_.resize(1);
        endpoint.posted_fifo_[0].assign(wrs);
    }
#endif
};

class TransferEngineImplTestPeer {
   public:
    // An engine over an existing transport, which the caller keeps.
    static void bind(TransferEngineImpl &engine,
                     std::shared_ptr<TransferMetadata> metadata,
                     const std::string &server_name, Transport *transport) {
        engine.metadata_ = metadata;
        engine.local_server_name_ = server_name;
        engine.multi_transports_ = std::make_unique<MultiTransport>(
            metadata, engine.local_server_name_);
        engine.multi_transports_->transport_map_["rdma"] =
            std::shared_ptr<Transport>(metadata, transport);
    }
};

}  // namespace mooncake

namespace {

// Verbs for contexts without a device. The definitions at the end of this file
// send calls on `pd`, and on the QPs and MRs made from it, here and the rest
// to libibverbs. QPs on `notify_cq` are notification QPs, the others data QPs.
struct FakeVerbs {
    FakeVerbs() {
        verbs.abi_compat = this;
        verbs.ops.post_recv = postRecv;
        verbs.ops.post_send = postSend;
        pd.context = &verbs;
    }

    static FakeVerbs *of(const ibv_pd *pd) {
        return pd && pd->context && pd->context->ops.post_recv == postRecv
                   ? static_cast<FakeVerbs *>(pd->context->abi_compat)
                   : nullptr;
    }

    // Runs before each QP creation, QP state change and registration.
    void call() {
        if (on_call) on_call();
    }

    ibv_qp *createQp(const ibv_qp_init_attr &attr) {
        call();
        std::lock_guard<std::mutex> guard(mutex);
        auto &qp = *qps.emplace_back(std::make_unique<ibv_qp>());
        qp.context = &verbs;
        qp.pd = &pd;
        qp.send_cq = attr.send_cq;
        qp.recv_cq = attr.recv_cq;
        qp.qp_context = attr.qp_context;
        qp.qp_num = first_qp_num + static_cast<uint32_t>(qps.size());
        if (qp.send_cq == &notify_cq) {
            ++notify_qps;
            ++live_notify_qps;
        }
        return &qp;
    }

    void destroyQp(const ibv_qp &qp) {
        if (qp.send_cq == &notify_cq) --live_notify_qps;
        std::lock_guard<std::mutex> guard(mutex);
        overlaps += changing.count(&qp);
    }

    // Where RTR pointed a QP.
    struct Route {
        uint32_t dest_qp_num = 0;
        ibv_gid dgid{};
        uint8_t sgid_index = 0;
        uint16_t dlid = 0;
    };

    int modifyQp(const ibv_qp &qp, const ibv_qp_attr &attr, int mask) {
        {
            std::lock_guard<std::mutex> guard(mutex);
            overlaps += !changing.insert(&qp).second;
        }
        call();
        if (qp.send_cq == &notify_cq && attr.qp_state == IBV_QPS_RTR &&
            on_notify_rtr)
            on_notify_rtr();
        std::lock_guard<std::mutex> guard(mutex);
        changing.erase(&qp);
        if (mask & IBV_QP_DEST_QPN) {
            routes[qp.qp_num] = {attr.dest_qp_num, attr.ah_attr.grh.dgid,
                                 attr.ah_attr.grh.sgid_index,
                                 attr.ah_attr.dlid};
        }
        return 0;
    }

    Route route(uint32_t qp_num) {
        std::lock_guard<std::mutex> guard(mutex);
        return routes[qp_num];
    }

    ibv_mr *registerMr() {
        call();
        std::lock_guard<std::mutex> guard(mutex);
        if (fail_registrations_from &&
            ++registration_calls >= fail_registrations_from) {
            errno = ENOMEM;
            return nullptr;
        }
        auto &mr = *mrs.emplace_back(std::make_unique<ibv_mr>());
        mr.pd = &pd;
        ++registrations;
        ++live_mrs;
        return &mr;
    }

    ibv_context verbs{};
    ibv_pd pd{};
    ibv_cq notify_cq{};
    std::atomic<int> notify_qps{0}, live_notify_qps{0};
    std::atomic<int> registrations{0}, live_mrs{0}, sends{0};
    // State changes and destroys of a QP whose state change had not returned.
    std::atomic<int> overlaps{0};
    // From this registration on, ibv_reg_mr() fails; 0 never.
    int fail_registrations_from = 0;
    // QP numbers start after this, so that two peers never share one.
    uint32_t first_qp_num = 0;
    std::function<void()> on_call, on_notify_rtr;

   private:
    static int postRecv(ibv_qp *, ibv_recv_wr *, ibv_recv_wr **) { return 0; }
    static int postSend(ibv_qp *qp, ibv_send_wr *, ibv_send_wr **) {
        ++of(qp->pd)->sends;
        return 0;
    }

    std::mutex mutex;
    int registration_calls = 0;
    std::vector<std::unique_ptr<ibv_qp>> qps;
    std::unordered_set<const ibv_qp *> changing;
    std::vector<std::unique_ptr<ibv_mr>> mrs;
    std::unordered_map<uint32_t, Route> routes;
};

class InProcessRdmaTransport : public RdmaTransport {
   public:
    int sendHandshake(const std::string &peer_server_name,
                      const HandShakeDesc &local_desc,
                      HandShakeDesc &peer_desc) override {
        if (use_wire_) {
            if (local_desc.peer_qp_num.empty()) {
                const bool data = !local_desc.ready_ack;
                if (data) data_request_ = local_desc;
                if (data && around_data_rpc_) around_data_rpc_(false);
                int rc = RdmaTransport::sendHandshake(peer_server_name,
                                                      local_desc, peer_desc);
                if (data && around_data_rpc_) around_data_rpc_(true);
                return rc;
            }
            ++notify_rpcs_;
            if (before_notify_rpc_) before_notify_rpc_(local_desc);
            HandShakeDesc request = local_desc;
            if (peer_predates_lazy_) request.peer_qp_num.clear();
            int rc = RdmaTransport::sendHandshake(peer_server_name, request,
                                                  peer_desc);
            return after_notify_rpc_ ? after_notify_rpc_(rc, peer_desc) : rc;
        }
        if (!local_desc.ready_ack) {
            auto lifecycle_lock = RdmaContextTestPeer::tryLockEndpointLifecycle(
                *local_context_, local_desc.peer_nic_path);
            // Posting passes may briefly reacquire the gate while the RPC runs.
            // Still fail if a worker holds it throughout the handshake.
            const auto deadline = std::chrono::steady_clock::now() +
                                  std::chrono::milliseconds(500);
            while (!lifecycle_lock.owns_lock() &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
                lifecycle_lock = RdmaContextTestPeer::tryLockEndpointLifecycle(
                    *local_context_, local_desc.peer_nic_path);
            }
            if (!lifecycle_lock.owns_lock()) {
                lifecycle_gate_was_free_.store(false,
                                               std::memory_order_release);
                return ERR_ENDPOINT;
            }
            lifecycle_lock.unlock();

            std::unique_lock<std::mutex> lock(barrier_->mutex);
            ++barrier_->arrivals;
            barrier_->cv.notify_all();
            if (!barrier_->cv.wait_for(lock, std::chrono::seconds(5), [&] {
                    return barrier_->arrivals >= barrier_->required_arrivals ||
                           barrier_->released;
                })) {
                return ERR_ENDPOINT;
            }
            if (fail_after_barrier_) return failure_code_;
        }

        return peer_->onSetupRdmaConnections(local_desc, peer_desc);
    }

    bool lifecycleGateWasFree() const {
        return lifecycle_gate_was_free_.load(std::memory_order_acquire);
    }

    struct Barrier {
        std::mutex mutex;
        std::condition_variable cv;
        int arrivals = 0;
        int required_arrivals = 2;
        bool released = false;
    };

    RdmaContext *local_context_ = nullptr;
    InProcessRdmaTransport *peer_ = nullptr;
    std::shared_ptr<Barrier> barrier_;
    bool fail_after_barrier_ = false;
    int failure_code_ = ERR_ENDPOINT;
    // Send through the JSON encoding to the peer's handshake daemon.
    bool use_wire_ = false;
    // The peer does not read peer_qp_num, as a release before it existed.
    bool peer_predates_lazy_ = false;
    std::atomic<int> notify_rpcs_{0};  // Requests for a notification QP.
    HandShakeDesc data_request_;
    // Run on the sending thread, with no endpoint lock held: before (false)
    // and after (true) a data handshake, and around a request for a
    // notification QP. The last returns the result the sender sees and may
    // change the reply.
    std::function<void(bool)> around_data_rpc_;
    std::function<void(const HandShakeDesc &)> before_notify_rpc_;
    std::function<int(int, HandShakeDesc &)> after_notify_rpc_;
    // Run on the receiving end's handshake daemon when a request for a
    // notification QP arrives, before the endpoint sees it.
    std::function<void()> on_notify_request_;

    // Data completes at once: the tests are about the notification after it.
    Status submitTransferTask(
        const std::vector<TransferTask *> &task_list) override {
        for (auto *task : task_list) {
            task->slice_count = 1;
            Slice slice{};
            slice.task = task;
            slice.length = task->request[0].length;
            slice.markSuccess();
        }
        return Status::OK();
    }

   private:
    std::atomic<bool> lifecycle_gate_was_free_{true};
};

struct FakeRdmaPeer {
    std::shared_ptr<TransferMetadata> metadata;
    std::unique_ptr<InProcessRdmaTransport> transport;
    std::shared_ptr<Topology> topology;
    std::shared_ptr<RdmaContext> context;
    ibv_cq cq = {};
    std::unique_ptr<WorkerPool> worker_pool;
    std::string server_name;
    std::string device_name;
};

void initFakePeer(FakeRdmaPeer &peer, const std::string &server_name,
                  const std::string &device_name,
                  std::shared_ptr<InProcessRdmaTransport::Barrier> barrier) {
    peer.server_name = server_name;
    peer.device_name = device_name;
    peer.metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    peer.transport = std::make_unique<InProcessRdmaTransport>();
    RdmaTransportTestPeer::bindMetadata(*peer.transport, peer.metadata,
                                        server_name);

    peer.topology = std::make_shared<Topology>();
    ASSERT_EQ(
        peer.topology->parse("{\"cpu:0\": [[\"" + device_name + "\"], []]}"),
        0);
    RdmaTransportTestPeer::bindTopology(*peer.transport, peer.topology);

    peer.context =
        std::make_shared<RdmaContext>(*peer.transport, peer.device_name);
    RdmaContextTestPeer::bindFakeEndpointStore(*peer.context, &peer.cq);
    RdmaTransportTestPeer::addContext(*peer.transport, peer.context);

    peer.transport->local_context_ = peer.context.get();
    peer.transport->barrier_ = std::move(barrier);

    peer.worker_pool = std::make_unique<WorkerPool>(*peer.context);
    WorkerPoolTestPeer::stopWorkers(*peer.worker_pool);
}

void queueHandshakeSlice(FakeRdmaPeer &peer, const std::string &peer_nic_path,
                         Transport::Slice &slice,
                         Transport::TransferTask &task) {
    task = Transport::TransferTask();
    slice.task = &task;
    slice.status = Transport::Slice::PENDING;
    slice.peer_nic_path = peer_nic_path;
    slice.rdma.retry_cnt = 0;
    slice.rdma.max_retry_cnt = 8;
    WorkerPoolTestPeer::queueSlice(*peer.worker_pool, 0, peer_nic_path, &slice);
}

void installZeroQpEndpoint(FakeRdmaPeer &peer,
                           const std::string &peer_nic_path) {
    auto endpoint = std::make_shared<RdmaEndPoint>(*peer.context);
    ASSERT_EQ(endpoint->construct(&peer.cq, 0), 0);
    endpoint->setPeerNicPath(peer_nic_path);
    RdmaContextTestPeer::insertEndpointForTest(*peer.context, peer_nic_path,
                                               std::move(endpoint));
}

class RdmaEndPointStateTest : public ::testing::Test {
   protected:
    void SetUp() override {
        transport_ = new RdmaTransport();
        // Intentional leak: ~RdmaTransport dereferences metadata_, which is
        // null until install(). We only need it as RdmaContext's owner.
        MC_LSAN_IGNORE_OBJECT(transport_);
        context_ = std::make_unique<RdmaContext>(*transport_, "unused");
        endpoint_ = std::make_unique<RdmaEndPoint>(*context_);
    }

    void TearDown() override {
        endpoint_->destroyQP();
        RdmaContextTestPeer::clearAutoRecovery(*context_);
        RdmaContextTestPeer::clearCompletionQueues(*context_);
    }

    RdmaTransport *transport_ = nullptr;
    std::unique_ptr<RdmaContext> context_;
    std::unique_ptr<RdmaEndPoint> endpoint_;
};

#ifdef WITH_METRICS
TEST(RdmaRailMetricsTest, CountsRetiredWrsOncePerCqe) {
    struct TestVerbs : ibv_context {
        ibv_wc cqe;
    } verbs{};
    RailCounters rail;
    FakeRdmaPeer peer;
    initFakePeer(peer, "rail-local:10000", "mlx5_0", nullptr);
    verbs.ops.poll_cq = [](ibv_cq *cq, int, ibv_wc *wc) {
        *wc = static_cast<TestVerbs *>(cq->context)->cqe;
        return 1;
    };
    peer.cq.context = &verbs;
    RdmaEndPoint endpoint(*peer.context);
    RdmaEndPointTestPeer::bindRailCounters(endpoint, &rail);

    Transport::TransferTask task{};
    Transport::Slice slices[7]{};
    for (size_t i = 0; i < std::size(slices); ++i) {
        auto &slice = slices[i];
        slice.task = &task;
        slice.status = Transport::Slice::POSTED;
        slice.peer_nic_path = "rail-peer:10000@mlx5_1";
        slice.length = i + 1;
        slice.rdma.endpoint = &endpoint;
        slice.rdma.qp_index = 0;
    }
    const auto poll = [&](size_t index, ibv_wc_status status, int interval,
                          int outstanding) {
        peer.context->cqOutstandingCount(0)->store(outstanding);
        verbs.cqe.wr_id = reinterpret_cast<uint64_t>(&slices[index]);
        verbs.cqe.status = status;
        auto &signal_interval = globalConfig().rdma_signal_interval;
        const auto previous_interval = signal_interval;
        signal_interval = interval;
        EXPECT_EQ(WorkerPoolTestPeer::performPollCq(*peer.worker_pool), 1);
        signal_interval = previous_interval;
        EXPECT_EQ(peer.context->cqOutstandingCount(0)->load(), 0);
        return WorkerPoolTestPeer::lastPollTs(*peer.worker_pool);
    };

    // Interval 1 has no FIFO and a zero timestamp is ignored.
    slices[0].ts = 0;
    poll(0, IBV_WC_SUCCESS, 1, 1);
    EXPECT_EQ(rail.completions.load(), 1);
    EXPECT_EQ(rail.latency_ns.load(), 0);

    const auto post_ts = getCurrentTimeInNano();
    slices[3].ts = post_ts;
    RdmaEndPointTestPeer::seedPostedFifo(endpoint,
                                         {&slices[1], &slices[2], &slices[3]});
    const auto poll_ts = poll(3, IBV_WC_SUCCESS, 4, 3);
    ASSERT_GT(poll_ts, static_cast<uint64_t>(post_ts));
    const auto latency = 3 * (poll_ts - post_ts);
    EXPECT_EQ(rail.completions.load(), 4);
    EXPECT_EQ(rail.bytes.load(), 10);
    EXPECT_EQ(rail.latency_ns.load(), latency);

    // The FIFO suppresses a CQE for an already retired WR.
    poll(3, IBV_WC_SUCCESS, 4, 0);
    EXPECT_EQ(rail.completions.load(), 4);
    EXPECT_EQ(rail.bytes.load(), 10);

    slices[5].ts = std::numeric_limits<int64_t>::max();
    RdmaEndPointTestPeer::seedPostedFifo(endpoint, {&slices[4], &slices[5]});
    poll(5, IBV_WC_REM_ACCESS_ERR, 4, 2);
    poll(6, IBV_WC_WR_FLUSH_ERR, 1, 1);
    EXPECT_EQ(rail.completions.load(), 7);
    EXPECT_EQ(rail.bytes.load(), 28);
    EXPECT_EQ(rail.latency_ns.load(), latency);
    EXPECT_EQ(rail.errors.load(), 1);
}
#endif

TEST_F(RdmaEndPointStateTest, WaitingReadyAckIsConnectedButNotReadyToSend) {
    RdmaEndPointTestPeer::setStatus(*endpoint_,
                                    RdmaEndPoint::CONNECTED_WAIT_READY_ACK);

    EXPECT_TRUE(endpoint_->connected());
    EXPECT_FALSE(endpoint_->readyToSend());
}

TEST_F(RdmaEndPointStateTest, ConnectedIsReadyToSend) {
    RdmaEndPointTestPeer::setStatus(*endpoint_, RdmaEndPoint::CONNECTED);

    EXPECT_TRUE(endpoint_->connected());
    EXPECT_TRUE(endpoint_->readyToSend());
}

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
TEST_F(RdmaEndPointStateTest, LimitedSubmitLeavesDeferredSuffixQueued) {
    Transport::Slice first{};
    Transport::Slice deferred{};
    std::vector<Transport::Slice *> queued{&first, &deferred};
    std::vector<Transport::Slice *> failed;

    endpoint_->submitPostSendLimited(queued, failed, 1);

    ASSERT_EQ(failed.size(), 1u);
    EXPECT_EQ(failed.front(), &first);
    ASSERT_EQ(queued.size(), 1u);
    EXPECT_EQ(queued.front(), &deferred);
}
#endif

TEST_F(RdmaEndPointStateTest, ReadyAckTimeoutOnlyAppliesToWaitingState) {
    RdmaEndPointTestPeer::setReadyWaitStartTs(*endpoint_, 1);

    RdmaEndPointTestPeer::setStatus(*endpoint_,
                                    RdmaEndPoint::CONNECTED_WAIT_READY_ACK);
    EXPECT_TRUE(endpoint_->readyAckTimedOut());

    RdmaEndPointTestPeer::setStatus(*endpoint_, RdmaEndPoint::CONNECTED);
    EXPECT_FALSE(endpoint_->readyAckTimedOut());
}

TEST_F(RdmaEndPointStateTest, ReadyAckWithSamePeerQpMarksEndpointReady) {
    endpoint_->setPeerNicPath("peer@nic");
    RdmaEndPointTestPeer::setPeerQpNums(*endpoint_, {11, 22});
    RdmaEndPointTestPeer::setReadyWaitStartTs(*endpoint_, 1);
    RdmaEndPointTestPeer::setStatus(*endpoint_,
                                    RdmaEndPoint::CONNECTED_WAIT_READY_ACK);

    RdmaEndPoint::HandShakeDesc peer_desc;
    peer_desc.ready_ack = true;
    peer_desc.ready_ack_supported = true;
    peer_desc.qp_num = {11, 22};
    RdmaEndPoint::HandShakeDesc local_desc;

    EXPECT_EQ(0, endpoint_->setupConnectionsByPassive(peer_desc, local_desc));
    EXPECT_TRUE(local_desc.reply_msg.empty());
    EXPECT_TRUE(endpoint_->connected());
    EXPECT_TRUE(endpoint_->readyToSend());
    EXPECT_FALSE(endpoint_->readyAckTimedOut());
}

TEST_F(RdmaEndPointStateTest, StaleReadyAckWithDifferentPeerQpDoesNotReset) {
    endpoint_->setPeerNicPath("peer@nic");
    RdmaEndPointTestPeer::setPeerQpNums(*endpoint_, {11, 22});
    RdmaEndPointTestPeer::setReadyWaitStartTs(*endpoint_, 1);
    RdmaEndPointTestPeer::setStatus(*endpoint_,
                                    RdmaEndPoint::CONNECTED_WAIT_READY_ACK);

    RdmaEndPoint::HandShakeDesc peer_desc;
    peer_desc.ready_ack = true;
    peer_desc.ready_ack_supported = true;
    peer_desc.qp_num = {33, 44};
    RdmaEndPoint::HandShakeDesc local_desc;

    EXPECT_EQ(ERR_REJECT_HANDSHAKE,
              endpoint_->setupConnectionsByPassive(peer_desc, local_desc));
    EXPECT_FALSE(local_desc.reply_msg.empty());
    EXPECT_TRUE(endpoint_->connected());
    EXPECT_FALSE(endpoint_->readyToSend());
    EXPECT_TRUE(endpoint_->readyAckTimedOut());
}

TEST_F(RdmaEndPointStateTest,
       StaleActiveHandshakeReplyDoesNotConnectReconstructedEndpoint) {
    TransferMetadata server_metadata(P2PHANDSHAKE);
    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_NE(port, 0);
    const std::string host = globalConfig().use_ipv6 ? "::1" : "127.0.0.1";
    const std::string peer_server_name =
        maybeWrapIpV6(host) + ":" + std::to_string(port);

    std::mutex callback_mutex;
    std::condition_variable callback_cv;
    bool callback_started = false;
    bool release_reply = false;
    // Hold the Q1 reply until the test has reconstructed the endpoint as Q2.
    ASSERT_EQ(server_metadata.startHandshakeDaemon(
                  [&](const RdmaEndPoint::HandShakeDesc &peer_desc,
                      RdmaEndPoint::HandShakeDesc &local_desc) {
                      std::unique_lock<std::mutex> lock(callback_mutex);
                      callback_started = true;
                      callback_cv.notify_all();
                      callback_cv.wait(lock, [&] { return release_reply; });

                      local_desc.local_nic_path = peer_desc.peer_nic_path;
                      local_desc.peer_nic_path = peer_desc.local_nic_path;
                      local_desc.local_gid =
                          "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00";
                      local_desc.local_lid = 0;
                      local_desc.qp_num.clear();
                      local_desc.ready_ack_supported = false;
                      return 0;
                  },
                  port, sockfd),
              0);

    auto client_metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    RdmaTransportTestPeer::bindMetadata(*transport_, client_metadata,
                                        "rdma-endpoint-state-client");

    // Zero QPs keep the regression hardware-free while still exercising the
    // real active-handshake and reconstruct state transitions.
    ibv_cq fake_cq = {};
    RdmaContextTestPeer::bindCompletionQueue(*context_, &fake_cq);
    ASSERT_EQ(endpoint_->construct(&fake_cq, 0), 0);
    endpoint_->setPeerNicPath(peer_server_name + "@peer-nic");

    auto active_result = std::async(std::launch::async, [&] {
        return endpoint_->setupConnectionsByActive();
    });

    bool observed_callback = false;
    {
        std::unique_lock<std::mutex> lock(callback_mutex);
        observed_callback = callback_cv.wait_for(
            lock, std::chrono::seconds(5), [&] { return callback_started; });
    }
    if (!observed_callback) {
        {
            std::lock_guard<std::mutex> lock(callback_mutex);
            release_reply = true;
        }
        callback_cv.notify_all();
        if (active_result.wait_for(std::chrono::seconds(5)) ==
            std::future_status::ready) {
            active_result.get();
        }
        FAIL() << "Active handshake did not reach the blocking callback";
    }

    const int reconstruct_result =
        RdmaEndPointTestPeer::reconstruct(*endpoint_);
    const bool connected_after_reconstruct = endpoint_->connected();

    // The successful Q1 reply is now stale and must not configure Q2.
    {
        std::lock_guard<std::mutex> lock(callback_mutex);
        release_reply = true;
    }
    callback_cv.notify_all();

    const int active_rc = active_result.get();
    ASSERT_EQ(reconstruct_result, 0);
    ASSERT_FALSE(connected_after_reconstruct);
    EXPECT_EQ(active_rc, ERR_ENDPOINT);
    EXPECT_FALSE(endpoint_->connected());
}

TEST_F(RdmaEndPointStateTest,
       StaleActiveAdvisoryDoesNotMutateNewPassiveConnection) {
    TransferMetadata server_metadata(P2PHANDSHAKE);
    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_NE(port, 0);
    const std::string host = globalConfig().use_ipv6 ? "::1" : "127.0.0.1";
    const std::string peer_server_name =
        maybeWrapIpV6(host) + ":" + std::to_string(port);

    std::mutex callback_mutex;
    std::condition_variable callback_cv;
    bool callback_started = false;
    bool release_reply = false;
    // Hold the Q1 reply until the test has reconstructed the endpoint as Q2.
    ASSERT_EQ(server_metadata.startHandshakeDaemon(
                  [&](const RdmaEndPoint::HandShakeDesc &peer_desc,
                      RdmaEndPoint::HandShakeDesc &local_desc) {
                      std::unique_lock<std::mutex> lock(callback_mutex);
                      callback_started = true;
                      callback_cv.notify_all();
                      callback_cv.wait(lock, [&] { return release_reply; });

                      local_desc.local_nic_path = peer_desc.peer_nic_path;
                      local_desc.peer_nic_path = peer_desc.local_nic_path;
                      local_desc.local_gid =
                          "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00";
                      local_desc.local_lid = 0;
                      local_desc.qp_num.clear();
                      local_desc.ready_ack_supported = false;
                      local_desc.auto_gid_reprobe_from = peer_desc.local_gid;
                      return 0;
                  },
                  port, sockfd),
              0);

    auto client_metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    RdmaTransportTestPeer::bindMetadata(*transport_, client_metadata,
                                        "rdma-endpoint-state-client");

    // Zero QPs keep the regression hardware-free while still exercising the
    // real active-handshake and reconstruct state transitions.
    ibv_cq fake_cq = {};
    RdmaContextTestPeer::bindCompletionQueue(*context_, &fake_cq);
    ASSERT_EQ(endpoint_->construct(&fake_cq, 0), 0);
    endpoint_->setPeerNicPath(peer_server_name + "@peer-nic");
    ibv_context fake_verbs = {};
    RdmaContextTestPeer::enableAutoRecovery(*context_, &fake_verbs);

    auto active_result = std::async(std::launch::async, [&] {
        return endpoint_->setupConnectionsByActive();
    });

    bool observed_callback = false;
    {
        std::unique_lock<std::mutex> lock(callback_mutex);
        observed_callback = callback_cv.wait_for(
            lock, std::chrono::seconds(5), [&] { return callback_started; });
    }
    if (!observed_callback) {
        {
            std::lock_guard<std::mutex> lock(callback_mutex);
            release_reply = true;
        }
        callback_cv.notify_all();
        if (active_result.wait_for(std::chrono::seconds(5)) ==
            std::future_status::ready) {
            active_result.get();
        }
        FAIL() << "Active handshake did not reach the blocking callback";
    }

    const int reconstruct_result =
        RdmaEndPointTestPeer::reconstruct(*endpoint_);
    const bool connected_after_reconstruct = endpoint_->connected();
    RdmaEndPoint::HandShakeDesc passive_request, passive_response;
    passive_request.local_nic_path = endpoint_->peerNicPath();
    passive_request.peer_nic_path = context_->nicPath();
    passive_request.local_gid = context_->gid();
    passive_request.ready_ack_supported = false;
    const int passive_rc =
        endpoint_->setupConnectionsByPassive(passive_request, passive_response);
    const bool passive_connected = endpoint_->connected();
    const auto live_before = endpoint_->autoGidCompletionToken();
    const auto selection_before =
        context_->preparePeerGidSelection(endpoint_->peerNicPath());

    // The successful Q1 reply is now stale and must not configure Q2.
    {
        std::lock_guard<std::mutex> lock(callback_mutex);
        release_reply = true;
    }
    callback_cv.notify_all();

    const int active_rc = active_result.get();
    ASSERT_EQ(reconstruct_result, 0);
    ASSERT_FALSE(connected_after_reconstruct);
    ASSERT_EQ(passive_rc, 0);
    ASSERT_TRUE(passive_connected);
    ASSERT_TRUE(live_before.valid);
    EXPECT_EQ(active_rc, 0);
    EXPECT_TRUE(endpoint_->connected());
    const auto selection_after =
        context_->preparePeerGidSelection(endpoint_->peerNicPath());
    EXPECT_EQ(selection_before.selection_epoch,
              selection_after.selection_epoch);
    EXPECT_EQ(selection_before.selection.gid, selection_after.selection.gid);
    const auto live_after = endpoint_->autoGidCompletionToken();
    EXPECT_EQ(live_after.selection_epoch, selection_after.selection_epoch);
    EXPECT_EQ(context_->recordAutoGidCompletion(
                  endpoint_->peerNicPath(),
                  {live_after.endpoint_id, live_after.selection_epoch}, false),
              AutoGidDataPathAction::kRetrySameGid);
}

TEST(RdmaEndpointLifecycleGateTest,
     BidirectionalActiveHandshakeDoesNotHoldLifecycleGateDuringRpc) {
    auto barrier = std::make_shared<InProcessRdmaTransport::Barrier>();
    FakeRdmaPeer peer_a;
    FakeRdmaPeer peer_b;

    ASSERT_NO_FATAL_FAILURE(
        initFakePeer(peer_a, "rdma-gate-a:10000", "mlx5_gate_a", barrier));
    ASSERT_NO_FATAL_FAILURE(
        initFakePeer(peer_b, "rdma-gate-b:10000", "mlx5_gate_b", barrier));
    peer_a.transport->peer_ = peer_b.transport.get();
    peer_b.transport->peer_ = peer_a.transport.get();

    const std::string a_to_b =
        MakeNicPath(peer_b.server_name, peer_b.device_name);
    const std::string b_to_a =
        MakeNicPath(peer_a.server_name, peer_a.device_name);

    ASSERT_NO_FATAL_FAILURE(installZeroQpEndpoint(peer_a, a_to_b));
    ASSERT_NO_FATAL_FAILURE(installZeroQpEndpoint(peer_b, b_to_a));

    Transport::Slice slice_a{};
    Transport::Slice slice_b{};
    Transport::TransferTask task_a;
    Transport::TransferTask task_b;
    queueHandshakeSlice(peer_a, a_to_b, slice_a, task_a);
    queueHandshakeSlice(peer_b, b_to_a, slice_b, task_b);

    auto active_a = std::async(std::launch::async, [&] {
        WorkerPoolTestPeer::performPostSend(*peer_a.worker_pool, 0);
    });
    auto active_b = std::async(std::launch::async, [&] {
        WorkerPoolTestPeer::performPostSend(*peer_b.worker_pool, 0);
    });

    ASSERT_EQ(active_a.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    ASSERT_EQ(active_b.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    active_a.get();
    active_b.get();

    WorkerPoolTestPeer::waitForSetups(*peer_a.worker_pool);
    WorkerPoolTestPeer::waitForSetups(*peer_b.worker_pool);

    EXPECT_TRUE(peer_a.transport->lifecycleGateWasFree());
    EXPECT_TRUE(peer_b.transport->lifecycleGateWasFree());

    auto endpoint_a = peer_a.context->findEndpoint(a_to_b);
    auto endpoint_b = peer_b.context->findEndpoint(b_to_a);
    ASSERT_NE(endpoint_a, nullptr);
    ASSERT_NE(endpoint_b, nullptr);
    EXPECT_TRUE(endpoint_a->readyToSend());
    EXPECT_TRUE(endpoint_b->readyToSend());

    WorkerPoolTestPeer::clearQueuedSlices(*peer_a.worker_pool);
    WorkerPoolTestPeer::clearQueuedSlices(*peer_b.worker_pool);
}

TEST(RdmaEndpointLifecycleGateTest, PendingHandshakeAllowsPostingAndCqPolling) {
    auto barrier = std::make_shared<InProcessRdmaTransport::Barrier>();
    barrier->required_arrivals =
        3;  // Keep both peer RPCs blocked until released.
    FakeRdmaPeer peer;

    ASSERT_NO_FATAL_FAILURE(
        initFakePeer(peer, "rdma-drain-a:10000", "mlx5_drain_a", barrier));
    peer.transport->fail_after_barrier_ = true;

    const std::string peer_nic_path =
        MakeNicPath("rdma-drain-b:10000", "mlx5_drain_b");
    ASSERT_NO_FATAL_FAILURE(installZeroQpEndpoint(peer, peer_nic_path));
    const std::string other_peer_path =
        MakeNicPath("rdma-drain-c:10000", "mlx5_drain_c");
    ASSERT_NO_FATAL_FAILURE(installZeroQpEndpoint(peer, other_peer_path));

    // The fake CQ is not a real verbs object. Clearing the native pointer keeps
    // the regression hardware-free while still proving the owner worker enters
    // its CQ poll path during the blocked active handshake.
    RdmaContextTestPeer::clearNativeCompletionQueue(*peer.context, 0);
    peer.context->cqOutstandingCount(0)->store(1, std::memory_order_relaxed);

    Transport::Slice slice{};
    Transport::TransferTask task;
    queueHandshakeSlice(peer, peer_nic_path, slice, task);
    slice.rdma.max_retry_cnt = 1;
    Transport::Slice other_slice{};
    Transport::TransferTask other_task;
    queueHandshakeSlice(peer, other_peer_path, other_slice, other_task);
    other_slice.rdma.max_retry_cnt = 1;

    auto active = std::async(std::launch::async, [&] {
        WorkerPoolTestPeer::performPostSend(*peer.worker_pool, 0);
        WorkerPoolTestPeer::performPostSend(*peer.worker_pool, 0);
    });

    {
        std::unique_lock<std::mutex> lock(barrier->mutex);
        EXPECT_TRUE(barrier->cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return barrier->arrivals >= 2;
        }));
    }

    EXPECT_EQ(active.wait_for(std::chrono::milliseconds(100)),
              std::future_status::ready);
    EXPECT_TRUE(WorkerPoolTestPeer::waitForPollTs(*peer.worker_pool,
                                                  std::chrono::seconds(5)));

    {
        std::lock_guard<std::mutex> lock(barrier->mutex);
        EXPECT_EQ(barrier->arrivals,
                  2);  // One RPC per peer across both passes.
        barrier->released = true;
    }
    barrier->cv.notify_all();

    ASSERT_EQ(active.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    active.get();

    WorkerPoolTestPeer::waitForSetups(*peer.worker_pool);
    WorkerPoolTestPeer::performPostSend(*peer.worker_pool, 0);
    EXPECT_EQ(slice.status, Transport::Slice::FAILED);
    EXPECT_EQ(other_slice.status, Transport::Slice::FAILED);
    WorkerPoolTestPeer::clearQueuedSlices(*peer.worker_pool);
}

class PendingHandshakeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        old_conn_pause_ttl_ = globalConfig().conn_pause_ttl_ms;
        globalConfig().conn_pause_ttl_ms = 0;
        const std::string name =
            ::testing::UnitTest::GetInstance()->current_test_info()->name();
        for (int i = 0; i < 2; ++i) {
            const auto nic = std::to_string(i);
            initFakePeer(peers[i], name + nic + ":10000", "local" + nic,
                         barrier);
            peers[i].transport->fail_after_barrier_ = true;
            paths[i] = MakeNicPath(name + ":10000", "remote" + nic);
            installZeroQpEndpoint(peers[i], paths[i]);
        }
    }
    void TearDown() override {
        release();
        for (auto &peer : peers) {
            if (!peer.worker_pool) continue;
            WorkerPoolTestPeer::waitForSetups(*peer.worker_pool);
            WorkerPoolTestPeer::clearQueuedSlices(*peer.worker_pool);
        }
        globalConfig().conn_pause_ttl_ms = old_conn_pause_ttl_;
    }
    void release() {
        {
            std::lock_guard<std::mutex> lock(barrier->mutex);
            barrier->released = true;
        }
        barrier->cv.notify_all();
    }
    void queue(int i) {
        queueHandshakeSlice(peers[i], paths[i], slices[i], tasks[i]);
    }
    void post(int i) {
        WorkerPoolTestPeer::performPostSend(*peers[i].worker_pool, 0);
    }
    void wait(int i) {
        WorkerPoolTestPeer::waitForSetups(*peers[i].worker_pool);
    }
    void expire(int i) {
        WorkerPoolTestPeer::expireSetups(*peers[i].worker_pool);
    }

    std::shared_ptr<InProcessRdmaTransport::Barrier> barrier =
        std::make_shared<InProcessRdmaTransport::Barrier>();
    FakeRdmaPeer peers[2];
    std::string paths[2];
    Transport::Slice slices[2]{};
    Transport::TransferTask tasks[2];
    int old_conn_pause_ttl_ = 0;
};

TEST_F(PendingHandshakeTest, CancellationDuringFirstPostStopsSecondQp) {
    Transport::BatchDesc batch{};
    batch.id = reinterpret_cast<Transport::BatchID>(&batch);
    batch.batch_size = 1;
    auto &task = batch.task_list.emplace_back();
    task.batch_id = batch.id;
    task.slice_count = 2;
    char data[2]{};
    std::vector<Transport::Slice *> pending, failed;
    for (size_t i = 0; i < 2; ++i) {
        auto &slice = slices[i];
        slice.task = &task;
        slice.source_addr = &data[i];
        slice.length = 1;
        slice.opcode = Transport::TransferRequest::WRITE;
        slice.status = Transport::Slice::PENDING;
        pending.push_back(&slice);
    }
    auto endpoint = peers[0].context->findEndpoint(paths[0]);
    RdmaEndPointTestPeer::FakePostSend posting(*endpoint, *peers[0].worker_pool,
                                               {}, 2);
    posting.cancel_on_first = &batch;
    endpoint->submitPostSend(pending, failed);
    EXPECT_EQ(posting.calls, 1u);
    EXPECT_EQ(posting.posted, std::vector<Transport::Slice *>{&slices[0]});
    EXPECT_EQ(pending, std::vector<Transport::Slice *>{&slices[1]});
    EXPECT_EQ(slices[1].status, Transport::Slice::PENDING);
    EXPECT_TRUE(failed.empty());
}

TEST_F(PendingHandshakeTest, NoCreditLeavesPendingCompletionContextUntouched) {
    auto endpoint = peers[0].context->findEndpoint(paths[0]);
    RdmaEndPointTestPeer::FakePostSend posting(*endpoint,
                                               *peers[0].worker_pool);
    queue(0);
    slices[0].length = 64;
    slices[0].rdma.auto_gid_token = {999, 888, true, true};
    auto *outstanding = peers[0].context->cqOutstandingCount(0);
    outstanding->store(globalConfig().max_cqe);
    post(0);
    EXPECT_EQ(posting.calls, 0u);
    EXPECT_EQ(outstanding->load(), globalConfig().max_cqe);
    EXPECT_EQ(WorkerPoolTestPeer::queuedSlices(*peers[0].worker_pool, paths[0]),
              (std::vector<Transport::Slice *>{&slices[0]}));
    outstanding->store(0);

    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(slices[0].rdma.endpoint, nullptr);
    EXPECT_EQ(slices[0].rdma.auto_gid_token.endpoint_id, 999u);
    EXPECT_EQ(slices[0].rdma.auto_gid_token.selection_epoch, 888u);
    EXPECT_TRUE(slices[0].rdma.auto_gid_token.valid);
    EXPECT_TRUE(slices[0].rdma.auto_gid_token.observe_success);
}

TEST_F(PendingHandshakeTest, ConstructedPrefixGetsCurrentCompletionContext) {
    auto endpoint = peers[0].context->findEndpoint(paths[0]);
    for (bool recovery_enabled : {true, false}) {
        SCOPED_TRACE(recovery_enabled);
        char payload[64]{};
        Transport::Slice candidates[3]{};
        std::vector<Transport::Slice *> pending, failed;
        for (auto &slice : candidates) {
            slice.source_addr = payload;
            slice.length = sizeof(payload);
            slice.opcode = Transport::TransferRequest::WRITE;
            slice.status = Transport::Slice::PENDING;
            slice.rdma.auto_gid_token = {999, 888, true, true};
            pending.push_back(&slice);
        }
        PeerAutoGidSelection selection;
        selection.recovery_enabled = recovery_enabled;
        selection.observe_success = true;
        selection.selection_epoch = 7;
        RdmaEndPointTestPeer::FakePostSend posting(
            *endpoint, *peers[0].worker_pool, selection);
        endpoint->submitPostSend(pending, failed);

        EXPECT_EQ(posting.calls, 1u);
        EXPECT_EQ(posting.posted,
                  (std::vector<Transport::Slice *>{&candidates[0]}));
        EXPECT_EQ(candidates[0].status, Transport::Slice::POSTED);
        EXPECT_EQ(pending, (std::vector<Transport::Slice *>{&candidates[1],
                                                            &candidates[2]}));
        EXPECT_TRUE(failed.empty());
        EXPECT_EQ(peers[0].context->cqOutstandingCount(0)->load(), 1);
        for (auto *slice : pending) {
            EXPECT_EQ(slice->status, Transport::Slice::PENDING);
            EXPECT_EQ(slice->rdma.endpoint, nullptr);
            EXPECT_EQ(slice->rdma.auto_gid_token.endpoint_id, 999u);
            EXPECT_EQ(slice->rdma.auto_gid_token.selection_epoch, 888u);
            EXPECT_TRUE(slice->rdma.auto_gid_token.valid);
            EXPECT_TRUE(slice->rdma.auto_gid_token.observe_success);
        }
    }
}

TEST_F(PendingHandshakeTest, ShutdownWaitsForPendingHandshake) {
    queue(0);
    post(0);
    auto shutdown =
        std::async(std::launch::async, [&] { peers[0].worker_pool.reset(); });
    EXPECT_EQ(shutdown.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    release();
    EXPECT_EQ(shutdown.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    shutdown.get();
}

TEST_F(PendingHandshakeTest, RpcFailureIsIsolatedAcrossLocalRnics) {
    globalConfig().conn_pause_ttl_ms = 10000;
    peers[0].transport->failure_code_ = peers[1].transport->failure_code_ =
        ERR_SOCKET;
    queue(0);
    queue(1);
    post(0);
    post(1);
    // Only admission waits expire; an admitted RPC must consume its result.
    expire(0);
    expire(1);
    post(0);
    post(1);
    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(slices[1].status, Transport::Slice::FAILED);
    release();
    wait(0);
    post(0);
    EXPECT_EQ(slices[0].status, Transport::Slice::FAILED);
    // New requests on either RNIC fail in cooldown without metadata retries.
    for (int i = 0; i < 2; ++i) {
        queue(i);
        post(i);
        EXPECT_EQ(slices[i].status, Transport::Slice::FAILED);
        EXPECT_EQ(slices[i].rdma.retry_cnt, 0);
    }
    EXPECT_EQ(barrier->arrivals, 1);
}

TEST_F(PendingHandshakeTest, NewSubmissionDiscardsCompletedIdleSetup) {
    release();
    // An expired queue's RPC finished while idle; the next request needs a new
    // RPC.
    std::promise<int> old_result;
    old_result.set_value(ERR_SOCKET);
    WorkerPoolTestPeer::setPendingSetup(
        *peers[0].worker_pool, paths[0],
        peers[0].context->findEndpoint(paths[0]), old_result.get_future());
    expire(0);
    queue(0);
    post(0);
    wait(0);
    EXPECT_EQ(barrier->arrivals, 1);
}

TEST_F(PendingHandshakeTest, CompletedSetupSurvivesOtherRnicCooldown) {
    globalConfig().conn_pause_ttl_ms = 10000;
    release();
    auto endpoint = peers[0].context->findEndpoint(paths[0]);
    std::promise<int> successful_setup;
    WorkerPoolTestPeer::setPendingSetup(*peers[0].worker_pool, paths[0],
                                        endpoint,
                                        successful_setup.get_future());
    queue(0);
    post(0);
    RdmaEndPointTestPeer::setStatus(*endpoint, RdmaEndPoint::CONNECTED);
    successful_setup.set_value(0);
    // Another RNIC fails after A connects, before A consumes its result.
    peers[1].transport->failure_code_ = ERR_SOCKET;
    queue(1);
    post(1);
    wait(1);
    post(1);
    EXPECT_EQ(slices[1].status, Transport::Slice::FAILED);
    post(0);
    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(WorkerPoolTestPeer::pendingSetups(*peers[0].worker_pool), 0u);
}

TEST_F(PendingHandshakeTest, ExpiredSetupDoesNotUseReleasedAdmission) {
    queue(0);
    queue(1);
    post(0);
    post(1);
    expire(1);
    // Release admission after B's deadline, without arming an RPC cooldown.
    release();
    wait(0);
    post(1);
    wait(1);
    EXPECT_EQ(slices[1].status, Transport::Slice::FAILED);
    EXPECT_EQ(barrier->arrivals, 1);
}

TEST_F(PendingHandshakeTest, PassiveConnectionBypassesPendingAdmission) {
    queue(0);
    queue(1);
    post(0);
    post(1);
    // An incoming handshake connects B while A still owns server admission.
    auto endpoint = peers[1].context->findEndpoint(paths[1]);
    RdmaEndPointTestPeer::setStatus(*endpoint, RdmaEndPoint::CONNECTED);
    expire(1);
    post(1);
    EXPECT_EQ(slices[1].status, Transport::Slice::PENDING);
    EXPECT_EQ(WorkerPoolTestPeer::pendingSetups(*peers[1].worker_pool), 0u);
    release();
    wait(0);
    EXPECT_EQ(barrier->arrivals, 1);
}

TEST_F(PendingHandshakeTest, InFlightDeadlinePreservesPassiveAndNewSlices) {
    auto endpoint = peers[0].context->findEndpoint(paths[0]);
    std::promise<int> result;
    WorkerPoolTestPeer::setPendingSetup(*peers[0].worker_pool, paths[0],
                                        endpoint, result.get_future());
    queue(0);
    post(0);
    expire(0);
    RdmaEndPointTestPeer::setStatus(*endpoint, RdmaEndPoint::CONNECTED);
    Transport::Slice fresh{};
    Transport::TransferTask fresh_task;
    queueHandshakeSlice(peers[0], paths[0], fresh, fresh_task);
    post(0);
    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(fresh.status, Transport::Slice::PENDING);
    result.set_value(0);
    post(0);
    EXPECT_EQ(WorkerPoolTestPeer::pendingSetups(*peers[0].worker_pool), 0u);
    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(fresh.status, Transport::Slice::PENDING);
}

TEST_F(PendingHandshakeTest, NewSlicesDoNotInheritExpiredAdmission) {
    queue(0);
    queue(1);
    post(0);
    post(1);
    expire(1);
    Transport::Slice fresh{};
    Transport::TransferTask fresh_task;
    queueHandshakeSlice(peers[1], paths[1], fresh, fresh_task);
    post(1);
    EXPECT_EQ(slices[1].status, Transport::Slice::FAILED);
    EXPECT_EQ(fresh.status, Transport::Slice::PENDING);
    EXPECT_EQ(fresh.rdma.retry_cnt, 0);
}

TEST_F(PendingHandshakeTest, IdleNonRpcErrorsRetireTheirEndpoint) {
    for (int error : {ERR_ENDPOINT, ERR_REJECT_HANDSHAKE}) {
        auto endpoint = peers[0].context->findEndpoint(paths[0]);
        std::promise<int> result;
        result.set_value(error);
        WorkerPoolTestPeer::setPendingSetup(*peers[0].worker_pool, paths[0],
                                            endpoint, result.get_future());
        const int errors =
            WorkerPoolTestPeer::railErrors(*peers[0].worker_pool, paths[0]);
        post(0);
        EXPECT_EQ(peers[0].context->findEndpoint(paths[0]), nullptr);
        EXPECT_EQ(
            WorkerPoolTestPeer::railErrors(*peers[0].worker_pool, paths[0]),
            errors + 1);
        installZeroQpEndpoint(peers[0], paths[0]);
    }
}

TEST_F(PendingHandshakeTest, IdleFailureDoesNotRetireReplacement) {
    auto old = peers[0].context->findEndpoint(paths[0]);
    std::promise<int> result;
    result.set_value(ERR_ENDPOINT);
    WorkerPoolTestPeer::setPendingSetup(*peers[0].worker_pool, paths[0], old,
                                        result.get_future());
    peers[0].context->deleteEndpointByPtr(old.get());
    installZeroQpEndpoint(peers[0], paths[0]);
    auto replacement = peers[0].context->findEndpoint(paths[0]);
    post(0);
    EXPECT_EQ(peers[0].context->findEndpoint(paths[0]), replacement);
    EXPECT_EQ(WorkerPoolTestPeer::railErrors(*peers[0].worker_pool, paths[0]),
              0);
}

TEST_F(PendingHandshakeTest, ZeroTtlAllowsNextHandshakeAfterRpcFailure) {
    release();
    peers[0].transport->failure_code_ = ERR_SOCKET;
    for (int attempt = 0; attempt < 2; ++attempt) {
        queue(0);
        post(0);
        wait(0);
        post(0);
        EXPECT_EQ(slices[0].status, Transport::Slice::FAILED);
        EXPECT_EQ(barrier->arrivals, attempt + 1);
    }
}

namespace {
using SetupBarrier = InProcessRdmaTransport::Barrier;

int waitForArrivals(SetupBarrier &barrier, int count,
                    std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(barrier.mutex);
    barrier.cv.wait_for(lock, timeout,
                        [&] { return barrier.arrivals >= count; });
    return barrier.arrivals;
}

void releaseBarrier(SetupBarrier &barrier) {
    {
        std::lock_guard<std::mutex> lock(barrier.mutex);
        barrier.released = true;
    }
    barrier.cv.notify_all();
}

// Queues one handshake slice from a fresh local peer to `server` and runs one
// posting round, which submits the handshake to the shared setup executor.
void startHandshake(FakeRdmaPeer &peer, const std::string &local,
                    const std::string &server,
                    std::shared_ptr<SetupBarrier> barrier, std::string &path,
                    Transport::Slice &slice, Transport::TransferTask &task) {
    initFakePeer(peer, local + ":10000", local, std::move(barrier));
    peer.transport->fail_after_barrier_ = true;
    path = MakeNicPath(server, "remote0");
    installZeroQpEndpoint(peer, path);
    queueHandshakeSlice(peer, path, slice, task);
    WorkerPoolTestPeer::performPostSend(*peer.worker_pool, 0);
}
}  // namespace

// The setup executor is shared by every local RNIC and engine in the process.
// Engines on one machine share a host and differ only in their handshake port,
// so a hung machine appears as several hung servers on one host. A burst of
// handshakes to it must not take every setup slot: a new connection to another
// host is still admitted.
TEST(SetupAdmissionTest, HungHostLeavesSlotsForOtherHosts) {
    const int old_conn_pause_ttl = globalConfig().conn_pause_ttl_ms;
    globalConfig().conn_pause_ttl_ms = 0;
    constexpr int kHungServers = 8;  // as many as the executor has threads
    constexpr int kPeers = kHungServers + 1;
    auto hung = std::make_shared<SetupBarrier>();
    auto other = std::make_shared<SetupBarrier>();
    hung->required_arrivals = other->required_arrivals = 1000;  // hold

    FakeRdmaPeer peers[kPeers];
    std::string paths[kPeers];
    Transport::Slice slices[kPeers]{};
    Transport::TransferTask tasks[kPeers];
    for (int i = 0; i < kPeers; ++i) {
        const bool is_other = i == kHungServers;
        const std::string server =
            is_other ? "admission-other:20000"
                     : "admission-hung:" + std::to_string(20001 + i);
        startHandshake(peers[i], "admission-local" + std::to_string(i), server,
                       is_other ? other : hung, paths[i], slices[i], tasks[i]);
    }

    // The other host's handshake started while the hung host's are held.
    EXPECT_EQ(waitForArrivals(*other, 1, std::chrono::seconds(2)), 1);
    // The hung host holds half of the 8 setup threads; the rest were deferred.
    EXPECT_EQ(waitForArrivals(*hung, kHungServers / 2, std::chrono::seconds(2)),
              kHungServers / 2);

    releaseBarrier(*hung);
    releaseBarrier(*other);
    for (auto &peer : peers) {
        WorkerPoolTestPeer::waitForSetups(*peer.worker_pool);
        WorkerPoolTestPeer::clearQueuedSlices(*peer.worker_pool);
    }
    globalConfig().conn_pause_ttl_ms = old_conn_pause_ttl;
}

// When part of a machine hangs, its RPCs fill that host's share of the slots.
// Once they have all stalled, one more handshake to the host is admitted, so
// healthy engines on the same machine are still reached one at a time; a
// second one waits while that probe is in flight.
TEST(SetupAdmissionTest, StalledHostAdmitsOneProbe) {
    const int old_conn_pause_ttl = globalConfig().conn_pause_ttl_ms;
    globalConfig().conn_pause_ttl_ms = 0;
    constexpr int kHungServers = 4;  // the host's share of 8 setup threads
    constexpr int kPeers = kHungServers + 2;
    auto hung = std::make_shared<SetupBarrier>();
    auto probe = std::make_shared<SetupBarrier>();
    auto next = std::make_shared<SetupBarrier>();
    hung->required_arrivals = probe->required_arrivals =
        next->required_arrivals = 1000;  // hold

    FakeRdmaPeer peers[kPeers];
    std::string paths[kPeers];
    Transport::Slice slices[kPeers]{};
    Transport::TransferTask tasks[kPeers];
    auto start = [&](int i, std::shared_ptr<SetupBarrier> barrier) {
        startHandshake(peers[i], "probe-local" + std::to_string(i),
                       "probe-host:" + std::to_string(21000 + i),
                       std::move(barrier), paths[i], slices[i], tasks[i]);
    };
    for (int i = 0; i < kHungServers; ++i) start(i, hung);
    EXPECT_EQ(waitForArrivals(*hung, kHungServers, std::chrono::seconds(2)),
              kHungServers);

    // Let every held RPC age past the executor's stall threshold (1 s).
    std::this_thread::sleep_for(std::chrono::milliseconds(1200));
    start(kHungServers, probe);
    EXPECT_EQ(waitForArrivals(*probe, 1, std::chrono::seconds(2)), 1);
    start(kHungServers + 1, next);
    EXPECT_EQ(waitForArrivals(*next, 1, std::chrono::milliseconds(300)), 0);

    releaseBarrier(*hung);
    releaseBarrier(*probe);
    releaseBarrier(*next);
    for (auto &peer : peers) {
        WorkerPoolTestPeer::waitForSetups(*peer.worker_pool);
        WorkerPoolTestPeer::clearQueuedSlices(*peer.worker_pool);
    }
    globalConfig().conn_pause_ttl_ms = old_conn_pause_ttl;
}

namespace {
class BlockingMetadataStorage : public MetadataStoragePlugin {
   public:
    bool get(const std::string &key, Json::Value &value) override {
        return getWithStatus(key, value) == GetResult::kFound;
    }
    GetResult getWithStatus(const std::string &key,
                            Json::Value &value) override {
        std::unique_lock<std::mutex> lock(mutex);
        ++reads;
        cv.notify_all();
        if (!cv.wait_for(lock, std::chrono::seconds(5),
                         [&] { return !held; }) ||
            fail)
            return GetResult::kUnavailable;
        auto it = values.find(key);
        if (it == values.end()) return GetResult::kNotFound;
        value = it->second;
        return GetResult::kFound;
    }
    bool set(const std::string &key, const Json::Value &value) override {
        std::lock_guard<std::mutex> lock(mutex);
        values[key] = value;
        return true;
    }
    bool remove(const std::string &key) override {
        std::lock_guard<std::mutex> lock(mutex);
        values.erase(key);
        return true;
    }
    void hold(bool fail_fetch = false) {
        std::lock_guard<std::mutex> lock(mutex);
        held = true;
        fail = fail_fetch;
        reads = 0;
    }
    void release() {
        std::lock_guard<std::mutex> lock(mutex);
        held = false;
        cv.notify_all();
    }
    bool waitForRead() {
        std::unique_lock<std::mutex> lock(mutex);
        return cv.wait_for(lock, std::chrono::seconds(1),
                           [&] { return reads > 0; });
    }
    std::atomic<int> reads{0};

   private:
    std::mutex mutex;
    std::condition_variable cv;
    std::unordered_map<std::string, Json::Value> values;
    bool held = false;
    bool fail = false;
};

class MetadataWithStorage : public TransferMetadata {
   public:
    explicit MetadataWithStorage(std::shared_ptr<MetadataStoragePlugin> storage)
        : TransferMetadata(std::move(storage)) {}
};
}  // namespace

class MetadataRetryTest : public PendingHandshakeTest {
   protected:
    void SetUp() override {
        old_metacache = globalConfig().metacache;
        old_interval = globalConfig().te_metadata_refresh_interval_seconds;
        globalConfig().metacache = true;
        globalConfig().te_metadata_refresh_interval_seconds = 0;
        PendingHandshakeTest::SetUp();
        storage = std::make_shared<BlockingMetadataStorage>();
        auto metadata = std::make_shared<MetadataWithStorage>(storage);
        peers[0].metadata = metadata;
        RdmaTransportTestPeer::bindMetadata(*peers[0].transport, metadata,
                                            peers[0].server_name);
        desc.name = getServerNameFromNicPath(paths[0]);
        desc.protocol = "rdma";
        desc.devices.push_back({"remote0", 0, "::1", ""});
        ASSERT_EQ(desc.topology.parse("{\"cpu:0\":[[\"remote0\"],[]]}"), 0);
        TransferMetadata::BufferDesc buffer{};
        buffer.name = "cpu:0";
        buffer.addr = 0x1000;
        buffer.length = 4096;
        buffer.rkey = {111};
        buffer.lkey = {1};
        desc.buffers.push_back(buffer);
        ASSERT_EQ(metadata->updateSegmentDesc(desc.name, desc), 0);
        id = metadata->getSegmentID(desc.name);
        ASSERT_NE(id, static_cast<SegmentID>(-1));
        queue(0);
        WorkerPoolTestPeer::clearQueuedSlices(*peers[0].worker_pool);
        slices[0].target_id = id;
        slices[0].rdma.dest_addr = 0x1000;
        slices[0].length = 64;
        slices[0].rdma.dest_rkey = 111;
        slices[0].rdma.retry_cnt = 1;
        auto endpoint = peers[0].context->findEndpoint(paths[0]);
        RdmaEndPointTestPeer::setStatus(*endpoint, RdmaEndPoint::CONNECTED);
    }
    void TearDown() override {
        if (storage) storage->release();
        if (peers[0].worker_pool)
            WorkerPoolTestPeer::waitForRetries(*peers[0].worker_pool);
        PendingHandshakeTest::TearDown();
        globalConfig().metacache = old_metacache;
        globalConfig().te_metadata_refresh_interval_seconds = old_interval;
    }
    void startRefresh(bool fail = false) {
        storage->hold(fail);
        WorkerPoolTestPeer::retry(*peers[0].worker_pool, slices[0]);
        WorkerPoolTestPeer::pollRetries(*peers[0].worker_pool);
        ASSERT_TRUE(storage->waitForRead());
    }
    void finishRefresh() {
        storage->release();
        WorkerPoolTestPeer::waitForRetries(*peers[0].worker_pool);
        post(0);
    }
    void checkRecovery() {
        desc.buffers[0].rkey[0] = 222;
        ASSERT_EQ(peers[0].metadata->updateSegmentDesc(desc.name, desc), 0);
        startRefresh();
        WorkerPoolTestPeer::expireRetries(*peers[0].worker_pool);
        // A different peer on the same posting worker still reaches posting.
        const auto healthy_path =
            MakeNicPath(desc.name + "-healthy", "remote0");
        installZeroQpEndpoint(peers[0], healthy_path);
        auto healthy_ep = peers[0].context->findEndpoint(healthy_path);
        RdmaEndPointTestPeer::setStatus(*healthy_ep, RdmaEndPoint::CONNECTED);
        Transport::Slice healthy{};
        Transport::TransferTask healthy_task;
        char payload[64]{};
        healthy.source_addr = payload;
        healthy.length = sizeof(payload);
        healthy.opcode = Transport::TransferRequest::WRITE;
        queueHandshakeSlice(peers[0], healthy_path, healthy, healthy_task);
        {
            RdmaEndPointTestPeer::FakePostSend posting(*healthy_ep,
                                                       *peers[0].worker_pool);
            post(0);
            EXPECT_EQ(posting.posted,
                      (std::vector<Transport::Slice *>{&healthy}));
            EXPECT_EQ(healthy.status, Transport::Slice::POSTED);
        }
        EXPECT_EQ(slices[0].rdma.dest_rkey, 111u);
        EXPECT_EQ(slices[0].rdma.retry_cnt, 1);
        EXPECT_EQ(storage->reads, 1);
        finishRefresh();
        EXPECT_EQ(slices[0].rdma.dest_rkey, 222u);
        EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
        EXPECT_EQ(slices[0].rdma.retry_cnt, 1);
        EXPECT_EQ(WorkerPoolTestPeer::pendingRetries(*peers[0].worker_pool),
                  0u);
        WorkerPoolTestPeer::clearQueuedSlices(*peers[0].worker_pool);
    }
    std::shared_ptr<BlockingMetadataStorage> storage;
    TransferMetadata::SegmentDesc desc{};
    SegmentID id = 0;
    bool old_metacache = true;
    uint64_t old_interval = 0;
};

TEST_F(MetadataRetryTest, CurrentRetryUsesRefreshedRkeyWithoutAnotherSubmit) {
    checkRecovery();
}

TEST_F(MetadataRetryTest, DisabledMetacacheStillRefreshesOutsideWorker) {
    globalConfig().metacache = false;
    checkRecovery();
}

TEST_F(MetadataRetryTest, FetchFailureFallsBackWithoutPoisoningSubmissions) {
    auto cached = peers[0].metadata->getCachedSegmentDescByID(id);
    startRefresh(true);
    finishRefresh();
    EXPECT_EQ(slices[0].rdma.dest_rkey, 111u);
    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(peers[0].metadata->getSegmentDescByID(id), cached);
    EXPECT_EQ(peers[0].metadata->getSegmentDescByID(id), cached);
    EXPECT_EQ(storage->reads, 1);

    // The same transfer can refresh again after a transient backend failure.
    WorkerPoolTestPeer::clearQueuedSlices(*peers[0].worker_pool);
    desc.buffers[0].rkey[0] = 222;
    ASSERT_EQ(peers[0].metadata->updateSegmentDesc(desc.name, desc), 0);
    startRefresh();
    finishRefresh();
    EXPECT_EQ(slices[0].rdma.dest_rkey, 222u);
    EXPECT_EQ(slices[0].status, Transport::Slice::PENDING);
    EXPECT_EQ(slices[0].rdma.retry_cnt, 1);
}

TEST_F(MetadataRetryTest, NewRetryDoesNotInheritExpiredAdmission) {
    auto &pool = *peers[0].worker_pool;
    storage->hold();
    queue(1);
    post(1);  // The other RNIC owns this server's RPC slot.
    WorkerPoolTestPeer::retry(pool, slices[0]);
    WorkerPoolTestPeer::pollRetries(pool);
    WorkerPoolTestPeer::expireRetries(pool);

    Transport::Slice fresh{};
    Transport::TransferTask task;
    queueHandshakeSlice(peers[0], paths[0], fresh, task);
    WorkerPoolTestPeer::clearQueuedSlices(pool);
    fresh.target_id = id;
    fresh.rdma.dest_addr = 0x1000;
    fresh.length = 64;
    WorkerPoolTestPeer::retry(pool, fresh);
    WorkerPoolTestPeer::pollRetries(pool);
    EXPECT_EQ(slices[0].status, Transport::Slice::FAILED);
    EXPECT_EQ(fresh.status, Transport::Slice::PENDING);
    EXPECT_EQ(storage->reads, 0);

    release();
    wait(1);
    WorkerPoolTestPeer::pollRetries(pool);
    ASSERT_TRUE(storage->waitForRead());
    finishRefresh();
    EXPECT_EQ(fresh.rdma.dest_rkey, 111u);
    EXPECT_EQ(fresh.status, Transport::Slice::PENDING);
}

TEST_F(MetadataRetryTest, ConcurrentRemovalDoesNotReuseDeletedDescriptor) {
    startRefresh();
    ASSERT_EQ(peers[0].metadata->removeLocalSegment(desc.name), 0);
    finishRefresh();
    EXPECT_EQ(slices[0].status, Transport::Slice::FAILED);
    EXPECT_EQ(peers[0].metadata->getCachedSegmentDescByID(id), nullptr);
}

TEST_F(MetadataRetryTest, RefreshAndHandshakeShareServerAdmissionAcrossRnics) {
    startRefresh();
    queue(1);
    post(1);
    EXPECT_EQ(barrier->arrivals, 0);
    EXPECT_EQ(slices[1].status, Transport::Slice::PENDING);
    finishRefresh();
    release();
    post(1);
    wait(1);
    EXPECT_EQ(barrier->arrivals, 1);
}

TEST_F(MetadataRetryTest, ShutdownWaitsForMetadataRpc) {
    startRefresh();
    auto shutdown =
        std::async(std::launch::async, [&] { peers[0].worker_pool.reset(); });
    EXPECT_EQ(shutdown.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    storage->release();
    EXPECT_EQ(shutdown.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    shutdown.get();
}

TEST_F(RdmaEndPointStateTest, ActiveAdvisoryAdvancesOnceAndBindsSelectedGid) {
    TransferMetadata server_metadata(P2PHANDSHAKE);
    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_NE(port, 0);
    const std::string host = globalConfig().use_ipv6 ? "::1" : "127.0.0.1";
    const std::string peer_server_name =
        maybeWrapIpV6(host) + ":" + std::to_string(port);
    std::vector<std::string> observed_gids;
    ASSERT_EQ(server_metadata.startHandshakeDaemon(
                  [&](const RdmaEndPoint::HandShakeDesc &peer_desc,
                      RdmaEndPoint::HandShakeDesc &local_desc) {
                      observed_gids.push_back(peer_desc.local_gid);
                      local_desc.local_nic_path = peer_desc.peer_nic_path;
                      local_desc.peer_nic_path = peer_desc.local_nic_path;
                      local_desc.local_gid = peer_desc.local_gid;
                      local_desc.local_lid = 0;
                      local_desc.qp_num.clear();
                      local_desc.ready_ack_supported = false;
                      // Repeating the original advice must not advance twice.
                      local_desc.auto_gid_reprobe_from = observed_gids.front();
                      return 0;
                  },
                  port, sockfd),
              0);
    auto client_metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    RdmaTransportTestPeer::bindMetadata(*transport_, client_metadata,
                                        "rdma-endpoint-state-client");
    ibv_cq fake_cq = {};
    RdmaContextTestPeer::bindCompletionQueue(*context_, &fake_cq);
    ASSERT_EQ(endpoint_->construct(&fake_cq, 0), 0);
    endpoint_->setPeerNicPath(peer_server_name + "@peer-nic");
    ibv_context fake_verbs = {};
    RdmaContextTestPeer::enableAutoRecovery(*context_, &fake_verbs);
    const auto initial =
        context_->preparePeerGidSelection(endpoint_->peerNicPath());
    ASSERT_EQ(endpoint_->setupConnectionsByActive(), 0);
    ASSERT_TRUE(endpoint_->connected());
    ASSERT_EQ(observed_gids.size(), 2u);
    EXPECT_EQ(observed_gids.front(), initial.selection.gid);
    EXPECT_NE(observed_gids.back(), initial.selection.gid);
    const auto selected =
        context_->preparePeerGidSelection(endpoint_->peerNicPath());
    EXPECT_EQ(observed_gids.back(), selected.selection.gid);
    EXPECT_NE(initial.selection_epoch, selected.selection_epoch);
    const auto token = endpoint_->autoGidCompletionToken();
    EXPECT_TRUE(token.valid);
    EXPECT_EQ(token.selection_epoch, selected.selection_epoch);
    EXPECT_EQ(context_->gid(), initial.selection.gid);
}

// Two engines without devices: fake verbs for every QP and registration, the
// real endpoint factory, and the real handshake daemon between them.
class LazyNotifyTest : public ::testing::Test {
   protected:
    using Desc = RdmaEndPoint::HandShakeDesc;
    static constexpr uint8_t kAddressA = 1, kAddressB = 2;

    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(
            initPeer(a_, verbs_a_, "mlx5_lazy_a", kAddressA));
        verbs_b_.first_qp_num = 100;
        ASSERT_NO_FATAL_FAILURE(
            initPeer(b_, verbs_b_, "mlx5_lazy_b", kAddressB));
        a_to_b_ = MakeNicPath(b_.server_name, b_.device_name);
        b_to_a_ = MakeNicPath(a_.server_name, a_.device_name);
        // Each publishes its segment as install() does, and the other finds
        // it in its cache, as after openSegment().
        ASSERT_NO_FATAL_FAILURE(publish(a_, b_));
        ASSERT_NO_FATAL_FAILURE(publish(b_, a_));
    }

    void TearDown() override {
        EXPECT_EQ(verbs_a_.overlaps + verbs_b_.overlaps, 0);
        globalConfig().rdma_notify_lazy = saved_lazy_;
        // The hooks capture test locals; endpoints are torn down later.
        verbs_a_.on_call = verbs_b_.on_call = nullptr;
        verbs_a_.on_notify_rtr = verbs_b_.on_notify_rtr = nullptr;
        for (auto *peer : {&a_, &b_}) {
            if (!peer->transport) continue;
            peer->transport->around_data_rpc_ = nullptr;
            peer->transport->before_notify_rpc_ = nullptr;
            peer->transport->after_notify_rpc_ = nullptr;
            peer->transport->on_notify_request_ = nullptr;
        }
    }

    static void initPeer(FakeRdmaPeer &peer, FakeVerbs &verbs,
                         const std::string &device_name, uint8_t address) {
        int sockfd = -1;
        const uint16_t port = findAvailableTcpPort(sockfd);
        ASSERT_NE(port, 0);
        const std::string host = globalConfig().use_ipv6 ? "::1" : "127.0.0.1";
        ASSERT_NO_FATAL_FAILURE(
            initFakePeer(peer, maybeWrapIpV6(host) + ":" + std::to_string(port),
                         device_name, nullptr));
        peer.transport->use_wire_ = true;
        RdmaContextTestPeer::bindFakeVerbs(*peer.context, &verbs.pd,
                                           &verbs.notify_cq, address);
        auto *transport = peer.transport.get();
        ASSERT_EQ(peer.metadata->startHandshakeDaemon(
                      [transport](const Desc &request, Desc &reply) {
                          if (!request.peer_qp_num.empty() &&
                              transport->on_notify_request_)
                              transport->on_notify_request_();
                          return transport->onSetupRdmaConnections(request,
                                                                   reply);
                      },
                      port, sockfd),
                  0);
    }

    static void publish(FakeRdmaPeer &from, FakeRdmaPeer &to) {
        ASSERT_EQ(
            RdmaTransportTestPeer::allocateLocalSegmentID(*from.transport), 0);
        auto local = from.metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
        ASSERT_NE(local, nullptr);
        ASSERT_EQ(to.metadata->addLocalSegment(
                      1, from.server_name,
                      std::make_shared<TransferMetadata::SegmentDesc>(*local)),
                  0);
    }

    // a opens the data connection, as its first transfer would.
    void connect() {
        ea_ = a_.context->endpoint(a_to_b_);
        ASSERT_NE(ea_, nullptr);
        ASSERT_EQ(ea_->setupConnectionsByActive(), 0);
        eb_ = b_.context->findEndpoint(b_to_a_);
        ASSERT_NE(eb_, nullptr);
        ASSERT_TRUE(ea_->readyToSend());
        ASSERT_TRUE(eb_->readyToSend());
    }

    // As connect(), with b on a release that predates MC_RDMA_NOTIFY_LAZY: its
    // endpoint creates the QP at connection setup and it does not read
    // peer_qp_num.
    void connectToOlderPeer() {
        ea_ = a_.context->endpoint(a_to_b_);
        globalConfig().rdma_notify_lazy = false;
        ASSERT_NO_FATAL_FAILURE(connect());
        globalConfig().rdma_notify_lazy = true;
        a_.transport->peer_predates_lazy_ = true;
    }

    // What a sees when b has no on-demand QP for it: every notification may
    // use TCP, after one request, and both data connections stay.
    void expectTcpFallback() {
        const auto data = RdmaEndPointTestPeer::dataQps(*eb_);
        // ERR_NOT_IMPLEMENTED is the one code sendNotifyByName() sends over
        // TCP instead.
        EXPECT_EQ(ea_->sendNotification(message_), ERR_NOT_IMPLEMENTED);
        EXPECT_EQ(ea_->sendNotification(message_), ERR_NOT_IMPLEMENTED);
        EXPECT_EQ(a_.transport->notify_rpcs_.load(), 1);
        EXPECT_EQ(verbs_a_.sends.load(), 0);
        EXPECT_EQ(verbs_a_.live_notify_qps.load(), 0);
        EXPECT_EQ(verbs_a_.live_mrs.load(), 0);
        EXPECT_FALSE(ea_->notificationNeedsReconnect());
        EXPECT_TRUE(ea_->readyToSend());
        EXPECT_TRUE(eb_->readyToSend());
        EXPECT_EQ(RdmaEndPointTestPeer::dataQps(*eb_), data);
    }

    // What a sees when b no longer has the data connection: this notification
    // may use TCP and sendNativeNotify() deletes a's endpoint.
    void expectStaleEndpoint() {
        EXPECT_EQ(ea_->sendNotification(message_), ERR_NOT_IMPLEMENTED);
        EXPECT_TRUE(ea_->notificationNeedsReconnect());
        EXPECT_EQ(verbs_a_.sends.load(), 0);
        for (auto *verbs : {&verbs_a_, &verbs_b_}) {
            EXPECT_EQ(verbs->live_notify_qps.load(), 0);
            EXPECT_EQ(verbs->live_mrs.load(), 0);
        }
    }

    static void retire(FakeRdmaPeer &peer, RdmaEndPoint &endpoint,
                       const std::string &path) {
        auto gate = peer.context->lockEndpointLifecycle(path);
        EXPECT_EQ(peer.context->deleteEndpointByPtr(&endpoint), 0);
    }

    // b's request for a QP reaches a while a's own first send is inside its
    // `call`-th verbs call for the QP: create, INIT, two registrations, RTR,
    // RTS. b gets no answer until a has finished that step, and then shares
    // the QP: one QP and two registrations per end, and both notifications go
    // out.
    void expectSharedQpWhenPeerAsksDuring(int call) {
        ASSERT_NO_FATAL_FAILURE(connect());
        std::promise<void> arrived;
        a_.transport->on_notify_request_ = [&] { arrived.set_value(); };
        std::atomic<int> calls{0};
        std::future<int> reverse;
        verbs_a_.on_call = [&] {
            if (++calls != call) return;
            reverse = std::async(std::launch::async, [&] {
                return eb_->sendNotification(message_);
            });
            ASSERT_EQ(arrived.get_future().wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            EXPECT_EQ(reverse.wait_for(std::chrono::milliseconds(20)),
                      std::future_status::timeout);
        };

        ASSERT_EQ(ea_->sendNotification(message_), 0);
        ASSERT_TRUE(reverse.valid());
        ASSERT_EQ(reverse.get(), 0);
        for (auto *verbs : {&verbs_a_, &verbs_b_}) {
            EXPECT_EQ(verbs->notify_qps.load(), 1);
            EXPECT_EQ(verbs->registrations.load(), 2);
            EXPECT_EQ(verbs->sends.load(), 1);
        }
    }

    // b's endpoint is retired, and with `destroy` also destroyed, while its
    // QP for a's request is moving to RTR. Neither waits for the device, and
    // b answers that the endpoint is gone.
    void expectStaleWhenRetiredDuringConnect(bool destroy) {
        ASSERT_NO_FATAL_FAILURE(connect());
        std::atomic<int> calls{0};
        std::future<bool> retiring;
        verbs_b_.on_call = [&] {
            if (++calls != 5) return;  // Create, INIT, two registrations, RTR.
            retiring = std::async(std::launch::async, [&] {
                retire(b_, *eb_, b_to_a_);
                return !destroy || eb_->finishDestroy();
            });
            EXPECT_EQ(retiring.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
        };

        expectStaleEndpoint();
        ASSERT_TRUE(retiring.valid());
        EXPECT_TRUE(retiring.get());
    }

    // Checks from another thread, since the caller may hold the mutex.
    static bool unlocked(FakeRdmaPeer &peer, RdmaEndPoint &endpoint,
                         const std::string &path) {
        return std::async(
                   std::launch::async,
                   [&] {
                       return RdmaEndPointTestPeer::lockIsFree(endpoint) &&
                              RdmaContextTestPeer::tryLockEndpointLifecycle(
                                  *peer.context, path)
                                  .owns_lock();
                   })
            .get();
    }

    const bool saved_lazy_ = globalConfig().rdma_notify_lazy;
    FakeVerbs verbs_a_, verbs_b_;
    FakeRdmaPeer a_, b_;
    std::string a_to_b_, b_to_a_;
    std::shared_ptr<RdmaEndPoint> ea_, eb_;
    const TransferMetadata::NotifyDesc message_{"name", "payload"};
};

TEST_F(LazyNotifyTest, FirstNotificationCreatesTheQpOnBothSides) {
    ASSERT_NO_FATAL_FAILURE(connect());
    EXPECT_EQ(a_.transport->data_request_.notify_qp_num, 0u);
    EXPECT_EQ(verbs_a_.notify_qps + verbs_b_.notify_qps, 0);
    EXPECT_EQ(verbs_a_.registrations + verbs_b_.registrations, 0);

    ASSERT_EQ(ea_->sendNotification(message_), 0);
    ASSERT_EQ(ea_->sendNotification(message_), 0);
    EXPECT_EQ(a_.transport->notify_rpcs_.load(), 1);
    EXPECT_EQ(verbs_a_.sends.load(), 2);
    for (auto *verbs : {&verbs_a_, &verbs_b_}) {
        EXPECT_EQ(verbs->notify_qps.load(), 1);
        EXPECT_EQ(verbs->registrations.load(), 2);
    }

    // Each QP points at the other, at the address of the data handshake.
    const uint32_t qa = RdmaEndPointTestPeer::notifyQpNum(*ea_);
    const uint32_t qb = RdmaEndPointTestPeer::notifyQpNum(*eb_);
    ASSERT_NE(qa, qb);
    const auto ra = verbs_a_.route(qa), rb = verbs_b_.route(qb);
    EXPECT_EQ(ra.dest_qp_num, qb);
    EXPECT_EQ(rb.dest_qp_num, qa);
    EXPECT_EQ(ra.dgid.raw[15], kAddressB);
    EXPECT_EQ(rb.dgid.raw[15], kAddressA);
    EXPECT_EQ(ra.dlid, kAddressB);
    EXPECT_EQ(rb.dlid, kAddressA);
    EXPECT_EQ(ra.sgid_index, kAddressA);
    EXPECT_EQ(rb.sgid_index, kAddressB);

    // A replay of the data handshake neither shows nor resets the new QP.
    Desc reply;
    ASSERT_EQ(b_.transport->onSetupRdmaConnections(a_.transport->data_request_,
                                                   reply),
              0);
    EXPECT_EQ(reply.notify_qp_num, 0u);
    EXPECT_EQ(b_.context->findEndpoint(b_to_a_), eb_);
    EXPECT_EQ(verbs_b_.live_notify_qps.load(), 1);
}

TEST_F(LazyNotifyTest, SetsUpWithoutEndpointLocks) {
    ASSERT_NO_FATAL_FAILURE(connect());
    // Data submission takes lock_ for every post and the lifecycle gate for
    // every batch, so no QP creation, QP state change or registration of the
    // setup may run under either.
    std::atomic<int> calls{0}, held{0};
    verbs_a_.on_call = [&] {
        ++calls;
        if (!unlocked(a_, *ea_, a_to_b_)) ++held;
    };
    verbs_b_.on_call = [&] {
        ++calls;
        if (!unlocked(b_, *eb_, b_to_a_)) ++held;
    };
    ASSERT_EQ(ea_->sendNotification(message_), 0);
    EXPECT_GT(calls.load(), 0);
    EXPECT_EQ(held.load(), 0);
}

// b's first notification finds the QP that a's request made b create, but not
// yet whether a has read the reply and connected: it asks a once.
TEST_F(LazyNotifyTest, PassiveEndAsksBeforeItsFirstSend) {
    ASSERT_NO_FATAL_FAILURE(connect());
    ASSERT_EQ(ea_->sendNotification(message_), 0);

    ASSERT_EQ(eb_->sendNotification(message_), 0);
    ASSERT_EQ(eb_->sendNotification(message_), 0);
    EXPECT_EQ(b_.transport->notify_rpcs_.load(), 1);
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_b_.sends.load(), 2);
}

// A notification from a shows that a has connected, so b asks nothing.
TEST_F(LazyNotifyTest, ReceiverRepliesWithoutARequest) {
    ASSERT_NO_FATAL_FAILURE(connect());
    ASSERT_EQ(ea_->sendNotification(message_), 0);

    auto received = RdmaEndPointTestPeer::receiveNotification(*eb_, message_);
    ASSERT_EQ(received.size(), 1u);
    EXPECT_EQ(received[0].name, message_.name);
    EXPECT_EQ(received[0].notify_msg, message_.notify_msg);

    ASSERT_EQ(eb_->sendNotification(message_), 0);
    EXPECT_EQ(verbs_b_.sends.load(), 1);
    EXPECT_EQ(b_.transport->notify_rpcs_.load(), 0);
}

// Both ends send their first notification at once. Each keeps one QP and
// both send afterwards without another request.
TEST_F(LazyNotifyTest, SimultaneousFirstSendsShareOneQpPerEnd) {
    ASSERT_NO_FATAL_FAILURE(connect());
    bool crossed = false;
    a_.transport->before_notify_rpc_ = [&](const Desc &) {
        if (std::exchange(crossed, true)) return;
        EXPECT_EQ(eb_->sendNotification(message_), 0);
    };

    ASSERT_EQ(ea_->sendNotification(message_), 0);
    ASSERT_EQ(ea_->sendNotification(message_), 0);
    ASSERT_EQ(eb_->sendNotification(message_), 0);
    EXPECT_EQ(verbs_a_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);
    EXPECT_EQ(a_.transport->notify_rpcs_.load(), 1);
    EXPECT_EQ(b_.transport->notify_rpcs_.load(), 1);
}

TEST_F(LazyNotifyTest, PeerRequestDuringCreationSharesTheQp) {
    expectSharedQpWhenPeerAsksDuring(4);  // a's second registration.
}

TEST_F(LazyNotifyTest, PeerRequestDuringConnectSharesTheQp) {
    expectSharedQpWhenPeerAsksDuring(5);  // a's RTR.
}

// A second sender on the same end waits for the first one's request.
TEST_F(LazyNotifyTest, ConcurrentFirstSendsMakeOneRequest) {
    ASSERT_NO_FATAL_FAILURE(connect());
    std::future<int> second;
    a_.transport->before_notify_rpc_ = [&](const Desc &) {
        second = std::async(std::launch::async,
                            [&] { return ea_->sendNotification(message_); });
    };

    ASSERT_EQ(ea_->sendNotification(message_), 0);
    ASSERT_EQ(second.get(), 0);
    EXPECT_EQ(a_.transport->notify_rpcs_.load(), 1);
    EXPECT_EQ(verbs_a_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_a_.sends.load(), 2);
}

// Data submission holds lock_ for every post, so a sender that may wait for
// the notification mutex never takes it: this one goes out while it is held.
TEST_F(LazyNotifyTest, SendsWithoutTheEndpointLock) {
    ASSERT_NO_FATAL_FAILURE(connect());
    ASSERT_EQ(ea_->sendNotification(message_), 0);

    std::future<int> sent;
    EXPECT_TRUE(RdmaEndPointTestPeer::withLock(*ea_, [&] {
        sent = std::async(std::launch::async,
                          [&] { return ea_->sendNotification(message_); });
        return sent.wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }));
    EXPECT_EQ(sent.get(), 0);
    EXPECT_EQ(verbs_a_.sends.load(), 2);
}

TEST_F(LazyNotifyTest, LoopbackOpensWithoutARequest) {
    auto self = a_.context->endpoint(b_to_a_);
    ASSERT_NE(self, nullptr);
    ASSERT_EQ(self->setupConnectionsByActive(), 0);
    EXPECT_EQ(verbs_a_.notify_qps.load(), 0);

    ASSERT_EQ(self->sendNotification(message_), 0);
    EXPECT_EQ(a_.transport->notify_rpcs_.load(), 0);
    const uint32_t qp = RdmaEndPointTestPeer::notifyQpNum(*self);
    EXPECT_EQ(verbs_a_.route(qp).dest_qp_num, qp);
}

TEST_F(LazyNotifyTest, SwitchedOffCreatesTheQpInTheDataHandshake) {
    globalConfig().rdma_notify_lazy = false;
    ASSERT_NO_FATAL_FAILURE(connect());
    EXPECT_NE(a_.transport->data_request_.notify_qp_num, 0u);
    for (auto *verbs : {&verbs_a_, &verbs_b_}) {
        EXPECT_EQ(verbs->notify_qps.load(), 1);
        EXPECT_EQ(verbs->registrations.load(), 2);
    }

    ASSERT_EQ(ea_->sendNotification(message_), 0);
    ASSERT_EQ(eb_->sendNotification(message_), 0);
    EXPECT_EQ(a_.transport->notify_rpcs_ + b_.transport->notify_rpcs_, 0);
}

// The older peer reads a's request as a ready ACK that names a notification
// QP it never saw, and rejects it. Its own notifications to a use TCP too,
// because a offered no QP in the data handshake.
TEST_F(LazyNotifyTest, OlderPeerFallsBackToTcp) {
    ASSERT_NO_FATAL_FAILURE(connectToOlderPeer());
    EXPECT_EQ(verbs_a_.notify_qps.load(), 0);
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);

    expectTcpFallback();
    EXPECT_EQ(eb_->sendNotification(message_), ERR_NOT_IMPLEMENTED);
    EXPECT_EQ(b_.transport->notify_rpcs_.load(), 0);
}

// With notifications off, the older peer accepts a's request as a repeated
// ready ACK and answers without a QP.
TEST_F(LazyNotifyTest, OlderPeerWithNotificationsOffFallsBackToTcp) {
    RdmaContextTestPeer::setNativeNotify(*b_.context, false);
    ASSERT_NO_FATAL_FAILURE(connectToOlderPeer());

    expectTcpFallback();
    EXPECT_EQ(verbs_b_.notify_qps.load(), 0);
}

TEST_F(LazyNotifyTest, PeerWithTheSwitchOffFallsBackToTcp) {
    ea_ = a_.context->endpoint(a_to_b_);
    globalConfig().rdma_notify_lazy = false;
    ASSERT_NO_FATAL_FAILURE(connect());

    expectTcpFallback();
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);
}

TEST_F(LazyNotifyTest, PeerWithNotificationsOffFallsBackToTcp) {
    RdmaContextTestPeer::setNativeNotify(*b_.context, false);
    ASSERT_NO_FATAL_FAILURE(connect());

    expectTcpFallback();
    EXPECT_EQ(verbs_b_.notify_qps.load(), 0);
}

TEST_F(LazyNotifyTest, PeerRegistrationFailureFallsBackToTcp) {
    ASSERT_NO_FATAL_FAILURE(connect());
    verbs_b_.fail_registrations_from = 2;  // b's receive buffer.

    expectTcpFallback();
    EXPECT_EQ(verbs_b_.live_notify_qps.load(), 0);
    EXPECT_EQ(verbs_b_.live_mrs.load(), 0);
    // The failure is sticky on b, like a failed post.
    EXPECT_EQ(eb_->sendNotification(message_), ERR_MEMORY);
    EXPECT_EQ(b_.transport->notify_rpcs_.load(), 0);
}

// Both ends open the data connection at once while b still exchanges its
// notification QP there, as an older release does.
TEST_F(LazyNotifyTest, SimultaneousDataHandshakesWithAnOlderPeerConnect) {
    ea_ = a_.context->endpoint(a_to_b_);
    globalConfig().rdma_notify_lazy = false;
    eb_ = b_.context->endpoint(b_to_a_);
    globalConfig().rdma_notify_lazy = true;
    ASSERT_NE(ea_, nullptr);
    ASSERT_NE(eb_, nullptr);
    // Both requests leave before either end has handled one, and both
    // replies are read after both ends have.
    struct Rendezvous {
        void arrive() {
            std::unique_lock<std::mutex> lock(mutex);
            ++arrived;
            cv.notify_all();
            EXPECT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                                    [this] { return arrived >= 2; }));
        }
        std::mutex mutex;
        std::condition_variable cv;
        int arrived = 0;
    } sent, replied;
    for (auto *peer : {&a_, &b_}) {
        peer->transport->around_data_rpc_ = [&](bool done) {
            (done ? replied : sent).arrive();
        };
    }

    auto active_a = std::async(std::launch::async,
                               [&] { return ea_->setupConnectionsByActive(); });
    EXPECT_EQ(eb_->setupConnectionsByActive(), 0);
    EXPECT_EQ(active_a.get(), 0);
    EXPECT_TRUE(ea_->readyToSend());
    EXPECT_TRUE(eb_->readyToSend());
    EXPECT_EQ(a_.context->findEndpoint(a_to_b_), ea_);
    EXPECT_EQ(b_.context->findEndpoint(b_to_a_), eb_);
}

// b handled the request but a never read the reply. That notification may use
// TCP; the next one offers the same QP, which b accepts again.
TEST_F(LazyNotifyTest, LostReplyOffersTheSameQpAgain) {
    ASSERT_NO_FATAL_FAILURE(connect());
    bool lost = false;
    a_.transport->after_notify_rpc_ = [&](int rc, Desc &reply) {
        if (std::exchange(lost, true)) return rc;
        reply = {};
        return ERR_SOCKET;
    };

    EXPECT_EQ(ea_->sendNotification(message_), ERR_NOT_IMPLEMENTED);
    EXPECT_FALSE(ea_->notificationNeedsReconnect());
    EXPECT_EQ(verbs_a_.sends.load(), 0);
    ASSERT_EQ(ea_->sendNotification(message_), 0);
    EXPECT_EQ(a_.transport->notify_rpcs_.load(), 2);
    EXPECT_EQ(verbs_a_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_a_.sends.load(), 1);
}

// The same loss under submitTransferWithNotify(): the notification of the
// completed batch is delivered once, over TCP.
TEST_F(LazyNotifyTest, BatchNotificationSurvivesALostReply) {
    ASSERT_NO_FATAL_FAILURE(connect());
    a_.transport->after_notify_rpc_ = [](int, Desc &reply) {
        reply = {};
        return ERR_SOCKET;
    };
    TransferEngineImpl engine(false);
    TransferEngineImplTestPeer::bind(engine, a_.metadata, a_.server_name,
                                     a_.transport.get());
    char byte{};
    Transport::TransferRequest request{};
    request.opcode = Transport::TransferRequest::WRITE;
    request.source = &byte;
    request.target_id = 1;
    request.length = 1;
    const auto batch = engine.allocateBatchID(1);
    ASSERT_TRUE(
        engine.submitTransferWithNotify(batch, {request}, message_).ok());

    std::vector<TransferMetadata::NotifyDesc> delivered;
    for (int poll = 0; poll < 2; ++poll) {
        Transport::TransferStatus status{};
        ASSERT_TRUE(engine.getBatchTransferStatus(batch, status).ok());
        ASSERT_EQ(status.s, Transport::TransferStatusEnum::COMPLETED);
        std::vector<TransferMetadata::NotifyDesc> inbox;
        b_.metadata->getNotifies(inbox);
        delivered.insert(delivered.end(), inbox.begin(), inbox.end());
    }
    ASSERT_EQ(delivered.size(), 1u);
    EXPECT_EQ(delivered[0].notify_msg, message_.notify_msg);
    EXPECT_EQ(verbs_a_.sends.load(), 0);
    a_.transport->after_notify_rpc_ = nullptr;
    EXPECT_TRUE(engine.freeBatchID(batch).ok());
}

TEST_F(LazyNotifyTest, MissingPeerEndpointIsStale) {
    ASSERT_NO_FATAL_FAILURE(connect());
    retire(b_, *eb_, b_to_a_);

    expectStaleEndpoint();
    EXPECT_EQ(verbs_b_.notify_qps.load(), 0);
}

// b replaced its endpoint; the new one has no connection to a's data QPs.
TEST_F(LazyNotifyTest, ReplacedPeerEndpointIsStale) {
    ASSERT_NO_FATAL_FAILURE(connect());
    retire(b_, *eb_, b_to_a_);
    ASSERT_NE(b_.context->endpoint(b_to_a_), nullptr);

    expectStaleEndpoint();
    EXPECT_EQ(verbs_b_.notify_qps.load(), 0);
}

// Requests that reach b's endpoint but name other data QPs on either side are
// stale. One without a notification QP is refused. b creates nothing.
TEST_F(LazyNotifyTest, RequestsForAnotherConnectionAreRefused) {
    ASSERT_NO_FATAL_FAILURE(connect());
    Desc request;
    a_.transport->before_notify_rpc_ = [&](const Desc &sent) {
        request = sent;
    };
    ASSERT_EQ(ea_->sendNotification(message_), 0);

    const std::vector<std::pair<std::function<void(Desc &)>, bool>> changes = {
        {[](Desc &r) { ++r.qp_num.front(); }, true},
        {[](Desc &r) { ++r.peer_qp_num.front(); }, true},
        {[](Desc &r) { r.notify_qp_num = 0; }, false},
    };
    for (size_t i = 0; i < changes.size(); ++i) {
        auto refused = request;
        changes[i].first(refused);
        Desc reply;
        EXPECT_NE(b_.transport->onSetupRdmaConnections(refused, reply), 0) << i;
        EXPECT_FALSE(reply.reply_msg.empty()) << i;
        EXPECT_EQ(reply.notify_stale_endpoint, changes[i].second) << i;
    }
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_b_.live_notify_qps.load(), 1);
    EXPECT_TRUE(eb_->readyToSend());
}

// A reply that names other data QPs comes from a connection a no longer has.
TEST_F(LazyNotifyTest, ReplyForAnotherConnectionIsStale) {
    ASSERT_NO_FATAL_FAILURE(connect());
    a_.transport->after_notify_rpc_ = [](int rc, Desc &reply) {
        ++reply.qp_num.front();
        return rc;
    };

    EXPECT_EQ(ea_->sendNotification(message_), ERR_NOT_IMPLEMENTED);
    EXPECT_TRUE(ea_->notificationNeedsReconnect());
    EXPECT_EQ(verbs_a_.sends.load(), 0);
    EXPECT_EQ(verbs_a_.live_notify_qps.load(), 0);
    EXPECT_EQ(verbs_a_.live_mrs.load(), 0);
}

// b's endpoint retires while b builds the QP for a's request: b installs
// nothing and a sends nothing on its own QP.
TEST_F(LazyNotifyTest, ReceiverRetiringDuringSetupInstallsNothing) {
    ASSERT_NO_FATAL_FAILURE(connect());
    bool retired = false;
    verbs_b_.on_call = [&] {
        if (!std::exchange(retired, true)) retire(b_, *eb_, b_to_a_);
    };

    expectStaleEndpoint();
    EXPECT_TRUE(retired);
    EXPECT_EQ(verbs_b_.notify_qps.load(), 1);
}

// Retirement stores DESTROYING before stopNotification() sets the
// notification error. b's endpoint is in between when its QP for a's request
// reaches RTR, and b does not answer with that QP.
TEST_F(LazyNotifyTest, ReceiverMarkedForDestructionRejectsTheQp) {
    ASSERT_NO_FATAL_FAILURE(connect());
    verbs_b_.on_notify_rtr = [&] {
        RdmaEndPointTestPeer::setStatus(*eb_, RdmaEndPoint::DESTROYING);
    };
    a_.transport->after_notify_rpc_ = [&](int rc, Desc &reply) {
        EXPECT_TRUE(eb_->retired());
        EXPECT_EQ(reply.notify_qp_num, 0u);
        EXPECT_TRUE(reply.notify_stale_endpoint);
        EXPECT_TRUE(eb_->finishDestroy());
        return rc;
    };
    expectStaleEndpoint();
}

// a's sender is in RTR when b's first notification asks a for a QP, and a's
// endpoint is retired. The listener thread that handles b's request also
// serves probes and TCP notifications: the retirement wakes it, and it does
// not wait for the device.
TEST_F(LazyNotifyTest, RetirementWakesPeerRequestDuringConnect) {
    ASSERT_NO_FATAL_FAILURE(connect());
    std::promise<void> arrived;
    a_.transport->on_notify_request_ = [&] { arrived.set_value(); };
    std::future<int> reverse;
    std::future<void> retiring;
    verbs_a_.on_notify_rtr = [&] {
        reverse = std::async(std::launch::async,
                             [&] { return eb_->sendNotification(message_); });
        ASSERT_EQ(arrived.get_future().wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(reverse.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        // Not on this thread: a retirement that waited for this RTR would
        // block the test here.
        retiring =
            std::async(std::launch::async, [&] { retire(a_, *ea_, a_to_b_); });
        EXPECT_EQ(reverse.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
    };

    EXPECT_EQ(ea_->sendNotification(message_), ERR_ENDPOINT);
    ASSERT_TRUE(reverse.valid());
    EXPECT_EQ(reverse.get(), ERR_NOT_IMPLEMENTED);
    EXPECT_TRUE(eb_->notificationNeedsReconnect());
    EXPECT_EQ(verbs_a_.sends.load() + verbs_b_.sends.load(), 0);
}

TEST_F(LazyNotifyTest, ReceiverRetiringDuringConnectIsStale) {
    expectStaleWhenRetiredDuringConnect(false);
}

TEST_F(LazyNotifyTest, ReceiverDestroyedDuringConnectIsStale) {
    expectStaleWhenRetiredDuringConnect(true);
}

// a's endpoint retires while a builds its QP: a releases it and asks b for
// nothing.
TEST_F(LazyNotifyTest, SenderRetiringDuringSetupSendsNoRequest) {
    ASSERT_NO_FATAL_FAILURE(connect());
    bool retired = false;
    verbs_a_.on_call = [&] {
        if (!std::exchange(retired, true)) retire(a_, *ea_, a_to_b_);
    };

    EXPECT_EQ(ea_->sendNotification(message_), ERR_ENDPOINT);
    EXPECT_TRUE(retired);
    EXPECT_EQ(a_.transport->notify_rpcs_.load(), 0);
    EXPECT_EQ(verbs_a_.notify_qps.load(), 1);
    EXPECT_EQ(verbs_a_.live_notify_qps.load(), 0);
    EXPECT_EQ(verbs_a_.live_mrs.load(), 0);
    EXPECT_EQ(verbs_b_.notify_qps.load(), 0);
}

}  // namespace

#undef ibv_query_port
extern "C" {
int ibv_query_port(ibv_context *context, uint8_t port,
                   _compat_ibv_port_attr *compat) {
    if (context != auto_gid_test_context || !auto_gid_test_context) {
        using QueryPort =
            int (*)(ibv_context *, uint8_t, _compat_ibv_port_attr *);
        static auto real_query =
            reinterpret_cast<QueryPort>(dlsym(RTLD_NEXT, "ibv_query_port"));
        return real_query ? real_query(context, port, compat) : ENOSYS;
    }
    auto *attr = reinterpret_cast<ibv_port_attr *>(compat);
    *attr = {};
    attr->gid_tbl_len = 2;
    return 0;
}
int _ibv_query_gid_ex(ibv_context *context, uint32_t port, uint32_t index,
                      ibv_gid_entry *entry, uint32_t flags, size_t entry_size) {
    if (context != auto_gid_test_context || !auto_gid_test_context) {
        using QueryGid = int (*)(ibv_context *, uint32_t, uint32_t,
                                 ibv_gid_entry *, uint32_t, size_t);
        static auto real_query =
            reinterpret_cast<QueryGid>(dlsym(RTLD_NEXT, "_ibv_query_gid_ex"));
        return real_query
                   ? real_query(context, port, index, entry, flags, entry_size)
                   : ENOSYS;
    }
    if (index >= 2) return EINVAL;
    *entry = {};
    entry->gid.raw[15] = index + 1;
    entry->gid_type = IBV_GID_TYPE_ROCE_V2;
    return 0;
}
ibv_qp *ibv_create_qp(ibv_pd *pd, ibv_qp_init_attr *attr) {
    if (auto *fake = FakeVerbs::of(pd)) return fake->createQp(*attr);
    using CreateQp = ibv_qp *(*)(ibv_pd *, ibv_qp_init_attr *);
    static auto real =
        reinterpret_cast<CreateQp>(dlsym(RTLD_NEXT, "ibv_create_qp"));
    return real ? real(pd, attr) : nullptr;
}
int ibv_modify_qp(ibv_qp *qp, ibv_qp_attr *attr, int mask) {
    if (auto *fake = FakeVerbs::of(qp->pd))
        return fake->modifyQp(*qp, *attr, mask);
    using ModifyQp = int (*)(ibv_qp *, ibv_qp_attr *, int);
    static auto real =
        reinterpret_cast<ModifyQp>(dlsym(RTLD_NEXT, "ibv_modify_qp"));
    return real ? real(qp, attr, mask) : ENOSYS;
}
int ibv_query_qp(ibv_qp *qp, ibv_qp_attr *attr, int mask,
                 ibv_qp_init_attr *init) {
    if (FakeVerbs::of(qp->pd)) {
        attr->qp_state = IBV_QPS_RESET;
        return 0;
    }
    using QueryQp = int (*)(ibv_qp *, ibv_qp_attr *, int, ibv_qp_init_attr *);
    static auto real =
        reinterpret_cast<QueryQp>(dlsym(RTLD_NEXT, "ibv_query_qp"));
    return real ? real(qp, attr, mask, init) : ENOSYS;
}
int ibv_destroy_qp(ibv_qp *qp) {
    if (auto *fake = FakeVerbs::of(qp->pd)) {
        fake->destroyQp(*qp);
        return 0;
    }
    using DestroyQp = int (*)(ibv_qp *);
    static auto real =
        reinterpret_cast<DestroyQp>(dlsym(RTLD_NEXT, "ibv_destroy_qp"));
    return real ? real(qp) : ENOSYS;
}
// <infiniband/verbs.h> turns ibv_reg_mr() into one of these two calls.
#undef ibv_reg_mr
ibv_mr *ibv_reg_mr(ibv_pd *pd, void *addr, size_t length, int access) {
    if (auto *fake = FakeVerbs::of(pd)) return fake->registerMr();
    using RegMr = ibv_mr *(*)(ibv_pd *, void *, size_t, int);
    static auto real = reinterpret_cast<RegMr>(dlsym(RTLD_NEXT, "ibv_reg_mr"));
    return real ? real(pd, addr, length, access) : nullptr;
}
ibv_mr *ibv_reg_mr_iova2(ibv_pd *pd, void *addr, size_t length, uint64_t iova,
                         unsigned int access) {
    if (auto *fake = FakeVerbs::of(pd)) return fake->registerMr();
    using RegMr = ibv_mr *(*)(ibv_pd *, void *, size_t, uint64_t, unsigned int);
    static auto real =
        reinterpret_cast<RegMr>(dlsym(RTLD_NEXT, "ibv_reg_mr_iova2"));
    return real ? real(pd, addr, length, iova, access) : nullptr;
}
int ibv_dereg_mr(ibv_mr *mr) {
    if (auto *fake = FakeVerbs::of(mr->pd)) {
        --fake->live_mrs;
        return 0;
    }
    using DeregMr = int (*)(ibv_mr *);
    static auto real =
        reinterpret_cast<DeregMr>(dlsym(RTLD_NEXT, "ibv_dereg_mr"));
    return real ? real(mr) : ENOSYS;
}
}
