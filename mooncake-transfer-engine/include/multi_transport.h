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

#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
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

class MultiTransport {
    friend class TransferEngineImpl;
    friend class TransferEngineImplTestPeer;
    friend class MultiTransportTestPeer;
    friend class MultiTransportBatchTestPeer;

   public:
    using BatchID = Transport::BatchID;
    using TransferRequest = Transport::TransferRequest;
    using TransferStatus = Transport::TransferStatus;
    using TransferStatusEnum = Transport::TransferStatusEnum;
    using BatchDesc = Transport::BatchDesc;

    MultiTransport(std::shared_ptr<TransferMetadata> metadata,
                   std::string &local_server_name);

    ~MultiTransport();

    struct ScatterSubmission {
        BatchID batch_id = static_cast<BatchID>(-1);
        std::vector<size_t> task_sizes;
    };

    BatchID allocateBatchID(size_t batch_size);

    // An OK or BatchCleanupDeferred return invalidates batch_id. A deferred
    // cleanup means in-flight transport work may still own transfer buffers.
    Status freeBatchID(BatchID batch_id);

    Status cancelBatch(BatchID batch_id);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest> &entries);

    struct PreparedTransfer {
        struct Group {
            std::vector<Transport::TransferTask *> tasks;
            Transport::PreparedPost post;
        };
        std::vector<TransferRequest> requests;
        std::vector<bool> drained;
        struct Peer {
            std::shared_ptr<TransferMetadata::SegmentDesc> desc;
            std::shared_ptr<std::atomic<bool>> closed;
        };
        std::map<Transport::SegmentID, Peer> peers;
        bool replayable = true;
#ifdef USE_ASCEND_HETEROGENEOUS
        // The staging transport rewrites the source in its working requests.
        std::vector<TransferRequest> working_requests;
#endif
        std::map<Transport *, Group> groups;
    };

    void closePreparedSegment(Transport::SegmentID id);
    Status prepareBatch(BatchID id, PreparedTransfer &plan);
    Status submitPreparedBatch(BatchID id, PreparedTransfer &plan);
    int pollPreparedBatch(BatchID id, PreparedTransfer &plan, bool failed);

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

    // Batch teardown accounting. No-ops when metrics are disabled.
    static void recordBatchFreeGraceRecovered();
    static void recordBatchFreeDeferred(bool pin_pending);

    // If `allows_reuse` is non-null it is written on every return. True means
    // this segment's transport is a function of `target_id` only, so the
    // caller may reuse the returned pointer for later requests with the same
    // `target_id`. False for mixed-protocol segments (comma in `protocol`) and
    // invalid IDs. Passing nullptr skips the flag.
    Status selectTransport(const TransferRequest &entry, Transport *&transport,
                           bool *allows_reuse = nullptr);

    // `pin_pending`, when non-null, is set on every return. True only when
    // every task has published a terminal status and the only thing keeping
    // the descriptor alive is an in-flight Slice::CompletionCallbackPin
    // (i.e. not a transfer that is still running).
    Status tryFreeBatchID(BatchID batch_id,
                          const std::function<void()> &before_delete,
                          bool *pin_pending = nullptr);

    void deferredCleanupLoop();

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

    // Each open peer has one invalidation flag shared by its live plans.
    std::mutex prepared_peers_mutex_;
    std::unordered_map<Transport::SegmentID, std::weak_ptr<std::atomic<bool>>>
        prepared_peers_;

    std::mutex deferred_cleanup_mutex_;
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
