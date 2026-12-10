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

#ifndef MULTI_TRANSPORT_H_
#define MULTI_TRANSPORT_H_

#include <array>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "transport/transport.h"
#include "task_congestion_status.h"

namespace mooncake {

// Snapshot of a batch that reached a terminal state. Drain copies this out
// of the ready queue and does not look the batch up again.
struct BatchCompletion {
    Transport::BatchID batch_id = 0;
    Transport::TransferStatus status{};
};

class TransferEngineImpl;
class TransferEngineImplTestPeer;
class MultiTransportTestPeer;
class MultiTransportBatchTestPeer;
class UnregisterQuiesceTestPeer;

class MultiTransport {
    friend class TransferEngineImpl;
    friend class TransferEngineImplTestPeer;
    friend class MultiTransportTestPeer;
    friend class MultiTransportBatchTestPeer;
    friend class UnregisterQuiesceTestPeer;

   public:
    using BatchID = Transport::BatchID;
    using TransferRequest = Transport::TransferRequest;
    using TransferStatus = Transport::TransferStatus;
    using TransferStatusEnum = Transport::TransferStatusEnum;
    using BatchDesc = Transport::BatchDesc;
    using TransferTask = Transport::TransferTask;

    MultiTransport(std::shared_ptr<TransferMetadata> metadata,
                   std::string &local_server_name);

    ~MultiTransport();

    // Installed by TransferEngineImpl: shared-lock admission around quiesce
    // span publish so unregister cannot dereg while a submit is mid-admit.
    using SubmitAdmissionFn =
        std::function<Status(const std::vector<TransferRequest> &entries,
                             const std::function<Status()> &publish_fn)>;
    void setSubmitAdmission(SubmitAdmissionFn fn) {
        submit_admission_ = std::move(fn);
    }

    struct ScatterSubmission {
        BatchID batch_id = static_cast<BatchID>(-1);
        std::vector<size_t> task_sizes;
    };

    BatchID allocateBatchID(size_t batch_size);

    // An OK or BatchCleanupDeferred return invalidates batch_id. A deferred
    // cleanup means in-flight transport work may still own transfer buffers.
    Status freeBatchID(BatchID batch_id);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest> &entries);

    Status submitScatter(const std::vector<TransferRequest> &entries,
                         ScatterSubmission &submission);

#ifdef ENABLE_MULTI_PROTOCOL
    Status mp_submitTransfer(BatchID batch_id,
                             const std::vector<TransferRequest> &entries,
                             std::string &proto);
#endif

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus &status);

    Status getTaskCongestionState(BatchID batch_id, size_t task_id,
                                  TaskCongestionState &state) const;

    Status getTaskCongestionDetail(BatchID batch_id, size_t task_id,
                                   TaskCongestionDetail &detail) const;

    Status getScatterRequestStatuses(
        BatchID batch_id, size_t task_id,
        std::vector<TransferStatusEnum> &request_statuses);

    // walk_tasks skips the finished-task counter shortcut and asks every task.
    Status getBatchTransferStatus(BatchID batch_id, TransferStatus &status,
                                  bool walk_tasks = false);

    // See TransferEngine::completionFd() / RFC #5164.
    int completionFd() const { return completion_fd_; }

    // See TransferEngine::enableBatchCompletionNotification().
    Status enableBatchCompletionNotification(BatchID batch_id);

    // See TransferEngine::drainCompletions().
    Status drainCompletions(std::vector<BatchCompletion> &out);

    // Passed to the rdma or rdma_twosided transport installed afterwards; see
    // TransferEngine::setRdmaNotifyEnabled().
    void setRdmaNotifyEnabled(std::optional<bool> enabled) {
        rdma_notify_enabled_ = enabled;
    }

    Transport *installTransport(const std::string &proto,
                                std::shared_ptr<Topology> topo);

    Transport *getTransport(const std::string &proto);

    /**
     * @brief Check if TCP is the only installed host transport.
     *
     * When only TCP is available (no RDMA, NVLink, etc.), local memcpy is
     * preferred over TCP loopback for same-host transfers. POSIX SHM is
     * intra-node only and does not change this classification.
     */
    bool isTcpOnly() const;

    std::vector<Transport *> listTransports();

    void *getBaseAddr();

    // Conservative peer routes, without constructing/routing a descriptor
    // batch.
    bool supportsParallelBatchSubmit(Transport::SegmentID peer);

   private:
    Status freeBatchID(BatchID batch_id,
                       const std::function<void()> &before_delete);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest> &entries,
                          std::vector<size_t> *task_sizes);

    Status selectTransports(const std::vector<TransferRequest> &entries,
                            std::vector<Transport *> &transports);

    // Stamp a task's submission time and direction for the metrics, before it
    // is posted to its transport.
    static void recordTaskStart(Transport::TransferTask &task,
                                const TransferRequest &request);

    // Record `task` in the metrics once, on the first poll or batch free that
    // observes a terminal `status` (COMPLETED, FAILED, CANCELED or TIMEOUT).
    static void recordTaskEnd(Transport::TransferTask &task,
                              const TransferStatus &status);

    // Record a finished `task` from the outcome the event-driven completion
    // callback saved, or else from its slice counters.
    static void recordFinishedTask(Transport::TransferTask &task);

    // True while the metrics record tasks.
    static bool metricsEnabled();

    // If `allows_reuse` is non-null it is written on every return. True means
    // this segment's transport is a function of `target_id` only, so the
    // caller may reuse the returned pointer for later requests with the same
    // `target_id`. False for mixed-protocol segments (comma in `protocol`) and
    // invalid IDs. Passing nullptr skips the flag.
    Status selectTransport(const TransferRequest &entry, Transport *&transport,
                           bool *allows_reuse = nullptr);

    Status tryFreeBatchID(BatchID batch_id,
                          const std::function<void()> &before_delete);

    void deferredCleanupLoop();

    void trackLiveBatch(BatchID batch_id);
    void untrackLiveBatch(BatchID batch_id);
    // Caller holds this batch's shard lock. With prune=true the caller must
    // hold a unique lock so settled spans can be dropped.
    bool memoryReferencedByBatch(BatchID batch_id, void *addr, size_t length,
                                 bool prune);
    // Scans each live-batch shard under a unique lock (cold unregister path).
    bool memoryBusy(void *addr, size_t length);
    // Block until no live batch still references [addr, addr+length).
    // Private; TransferEngineImpl::quiesceBeforeDeregister is the only
    // caller. Callers must pass the registered length (never 0). Returns
    // BatchBusy if timeout_ms elapses while still busy.
    // wait_idle_inject_ is null in production. Tests set it so a non-OK
    // Status other than BatchBusy can reach quiesceBeforeDeregister.
    using WaitIdleInjectFn = Status (*)(void *addr, size_t length,
                                        int64_t timeout_ms);
    WaitIdleInjectFn wait_idle_inject_ = nullptr;
    Status waitMemoryIdle(void *addr, size_t length, int64_t timeout_ms);

    // Stop a future or already-published event record from being delivered.
    // Does not delete the batch.
    void suppressCompletion(BatchDesc *batch);

    void enqueueTerminal(BatchID batch_id, TransferStatus status);

    static void onTerminal(void *ctx, BatchID batch_id, TransferStatus status);

#ifdef ENABLE_MULTI_PROTOCOL
    Status mp_selectTransport(const TransferRequest &entry,
                              Transport *&transport,
                              std::string &preferred_proto);
#endif

   private:
    std::shared_ptr<TransferMetadata> metadata_;
    std::string local_server_name_;
    std::optional<bool> rdma_notify_enabled_;
    std::map<std::string, std::shared_ptr<Transport>> transport_map_;
    RWSpinlock batch_desc_lock_;
    std::unordered_map<BatchID, std::shared_ptr<BatchDesc>> batch_desc_set_;
    SubmitAdmissionFn submit_admission_;

    std::mutex deferred_cleanup_mutex_;
    // Always-on live batch index for unregister quiesce (#5481).
    // Distinct from optional CONFIG_USE_BATCH_DESC_SET ownership map.
    // Sharded so concurrent allocate/free only contend on one stripe;
    // waitMemoryIdle (unregister) is the only full scan.
    static constexpr size_t kLiveBatchShards = 64;
    struct alignas(64) LiveBatchShard {
        // unique: track/untrack/publish/prune and unregister scans.
        mutable std::shared_mutex mu;
        std::unordered_set<BatchID> batches;
    };
    std::array<LiveBatchShard, kLiveBatchShards> live_batch_shards_{};
    // BatchID is a BatchDesc address. Drop alignment bits and mix the
    // rest so 16-byte allocation does not collapse onto 4 of 64 shards.
    static size_t liveBatchShard(BatchID batch_id) {
        uint64_t x = batch_id >> 4;
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ULL;
        x ^= x >> 27;
        return static_cast<size_t>(x % kLiveBatchShards);
    }

    void beginQuiescePublish(BatchID batch_id);
    void commitQuiesceSpans(BatchID batch_id,
                            const BatchDesc::QuiesceSpan *spans,
                            size_t span_count);
    // True while submit has not settled or slices are still outstanding.
    // quiesce_settled must be checked before slice counters so a mid-submit
    // flush that completes early cannot look idle.
    static bool taskStillOnWire(const TransferTask &task);
    // Caller holds a unique shard lock. Drops spans whose tasks are off-wire.
    void pruneSettledQuiesceSpans(BatchDesc &batch_desc);
    // Marks tasks whose submit has returned. Call on the submit thread
    // after submitTransferTask returns and before sealTaskSubmission.
    void settleQuiesceTasks(BatchID batch_id, size_t task_base);
    void cancelQuiescePublish(BatchID batch_id);
    std::condition_variable deferred_cleanup_cv_;
    std::unordered_map<BatchID, std::function<void()>>
        deferred_cleanup_batches_;
    bool stop_deferred_cleanup_ = false;
    std::thread deferred_cleanup_thread_;

    // Unbounded MPSC completion queue. CQ threads push; one drain thread
    // pops. The stub and every record are queue-owned heap nodes.
    // completion_tail_ is consumer-only. completion_queued_ counts linked
    // records so a write is needed only when the count leaves 0.
    using CompletionRecord = Transport::CompletionRecord;
    std::atomic<CompletionRecord *> completion_head_{nullptr};
    CompletionRecord *completion_tail_ = nullptr;
    CompletionRecord *completion_stub_ = nullptr;
    std::atomic<uint64_t> completion_queued_{0};
    int completion_fd_ = -1;

    void pushCompletion(CompletionRecord *node);
    // Single consumer. false when the consumer has observed an empty queue.
    // Drops the queue's ref on the previous tail.
    bool popCompletion(BatchCompletion &out);
};
}  // namespace mooncake

#endif  // MULTI_TRANSPORT_H_
