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

#ifndef TRANSFER_ENGINE_IMPL_H_
#define TRANSFER_ENGINE_IMPL_H_

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "batch_submit.h"
#include "tent/common/config.h"
#include "tent/common/config_lifecycle.h"
#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/runtime/admission_queue.h"
#include "tent/runtime/transport.h"
#include "tent/runtime/transport_selector.h"
#include "tent/runtime/hp_tcp_transport_config.h"

namespace mooncake {
class TransferEngineImplTestPeer;
namespace tent {

class Batch;
class Topology;
class Transport;
class SegmentDesc;
class AllocatedMemory;
class ControlService;
class SegmentTracker;
class Platform;
class ProxyManager;
class ProgressWorker;
struct MergeResult;

// How long a poll loop should pause before polling again. Zero means poll
// immediately.
//
// progressBatch takes progress_mutex_ every call, so an unthrottled loop does
// not just burn a core -- it contends with every other thread's submit and
// poll path. Hot for the first iterations so short transfers keep their
// latency, then exponential backoff to a cap.
std::chrono::microseconds nextPollDelay(uint64_t poll_count);

// One backoff step: yields while nextPollDelay is zero, sleeps after that.
void waitBeforeNextPoll(uint64_t poll_count);

struct LogicalTransferRuntimePolicy {
    uint64_t config_generation{0};
    int max_failover_attempts{kDefaultMaxFailoverAttempts};
    bool enable_auto_failover_on_poll{kDefaultAutoFailoverOnPoll};
};

// Routes ProxyManager's host-to-host hops of a staged request as the staged
// request itself was routed.
struct StagedRoute {
    Request request;
    SelectionResult route;  // Staged request's route, without staging.
};

struct TaskInfo {
    TransportType type{UNSPEC};
    int sub_task_id{-1};
    bool derived{false};  // merged by other tasks
    size_t physical_owner_task_id{std::numeric_limits<size_t>::max()};
    int xport_priority{0};                // transport priority (for fallback)
    int failover_count{0};                // number of failover attempts
    int metadata_refresh_retry_count{0};  // same-transport stale-cache retries
    std::atomic<bool> suppress_failover{false};  // permanent transport result
    LogicalTransferRuntimePolicy runtime_policy;
    uint64_t device_mask{~0ULL};  // Device mask for quota allocation
    std::string qp_pool;          // Named QP pool (RFC #2568 step 3), "" = none
    Request request;
    size_t public_length{0};  // Original API request; request may be merged.
    // Set on a staged request's host-to-host hops, which route with it.
    std::shared_ptr<const StagedRoute> staged_route;
    bool staging{false};
    bool staged_retried{false};
    bool cancel_requested{false};
    TransferStatusEnum status{TransferStatusEnum::PENDING};
    std::atomic<TransferStatusEnum> staging_status{TransferStatusEnum::PENDING};
    std::chrono::steady_clock::time_point start_time{};     // Request submit
    std::chrono::steady_clock::time_point dispatch_time{};  // Initial dispatch
    std::chrono::steady_clock::time_point post_time{};      // Initial post
    // Current physical attempt. Replaced before each transport submission;
    // post_time above intentionally remains the logical request's first post.
    // attempt_type is captured at attempt start so the attempt is attributed to
    // the transport that actually ran it, even if task.type is later
    // overwritten by failover before the attempt is finished.
    std::chrono::steady_clock::time_point attempt_post_time{};
    TransportType attempt_type{UNSPEC};
    bool attempt_active{false};
#if TENT_METRICS_ENABLED
    // Pairing tokens for lossless accounting. A token is set only when the
    // corresponding start was recorded, and is consumed before the terminal
    // observation so runtime enable/disable transitions cannot create an
    // unmatched start or finish.
    bool logical_observability_active{false};
    bool attempt_observability_active{false};
#endif
    // Failure attribution for tent_task_failures_total (first failure wins):
    // -1 = none, 0 = submit-stage, 1 = poll-stage. Set where the failure
    // originates and never overwritten, so a poll-observed failure stays
    // "poll" even when a later failover resubmit is synchronously rejected.
    // Invariant for integrators: mark submit failures before any recovery
    // attempt, so a task that recovers and later fails at poll still
    // attributes its root cause to submit.
    int8_t failure_stage{-1};

    TaskInfo() = default;

    TaskInfo(const TaskInfo& other)
        : type(other.type),
          sub_task_id(other.sub_task_id),
          derived(other.derived),
          physical_owner_task_id(other.physical_owner_task_id),
          xport_priority(other.xport_priority),
          failover_count(other.failover_count),
          metadata_refresh_retry_count(other.metadata_refresh_retry_count),
          suppress_failover(
              other.suppress_failover.load(std::memory_order_relaxed)),
          runtime_policy(other.runtime_policy),
          device_mask(other.device_mask),
          qp_pool(other.qp_pool),
          request(other.request),
          public_length(other.public_length),
          staged_route(other.staged_route),
          staging(other.staging),
          staged_retried(other.staged_retried),
          cancel_requested(other.cancel_requested),
          status(other.status),
          staging_status(other.staging_status.load(std::memory_order_relaxed)),
          start_time(other.start_time),
          dispatch_time(other.dispatch_time),
          post_time(other.post_time),
          attempt_post_time(other.attempt_post_time),
          attempt_type(other.attempt_type),
          attempt_active(other.attempt_active),
#if TENT_METRICS_ENABLED
          logical_observability_active(other.logical_observability_active),
          attempt_observability_active(other.attempt_observability_active),
#endif
          failure_stage(other.failure_stage) {
    }

    TaskInfo(TaskInfo&& other) noexcept
        : type(other.type),
          sub_task_id(other.sub_task_id),
          derived(other.derived),
          physical_owner_task_id(other.physical_owner_task_id),
          xport_priority(other.xport_priority),
          failover_count(other.failover_count),
          metadata_refresh_retry_count(other.metadata_refresh_retry_count),
          suppress_failover(
              other.suppress_failover.load(std::memory_order_relaxed)),
          runtime_policy(other.runtime_policy),
          device_mask(other.device_mask),
          qp_pool(std::move(other.qp_pool)),
          request(std::move(other.request)),
          public_length(other.public_length),
          staged_route(std::move(other.staged_route)),
          staging(other.staging),
          staged_retried(other.staged_retried),
          cancel_requested(other.cancel_requested),
          status(other.status),
          staging_status(other.staging_status.load(std::memory_order_relaxed)),
          start_time(other.start_time),
          dispatch_time(other.dispatch_time),
          post_time(other.post_time),
          attempt_post_time(other.attempt_post_time),
          attempt_type(other.attempt_type),
          attempt_active(other.attempt_active),
#if TENT_METRICS_ENABLED
          logical_observability_active(other.logical_observability_active),
          attempt_observability_active(other.attempt_observability_active),
#endif
          failure_stage(other.failure_stage) {
    }

    TaskInfo& operator=(const TaskInfo& other) {
        if (this != &other) {
            type = other.type;
            sub_task_id = other.sub_task_id;
            derived = other.derived;
            physical_owner_task_id = other.physical_owner_task_id;
            xport_priority = other.xport_priority;
            failover_count = other.failover_count;
            metadata_refresh_retry_count = other.metadata_refresh_retry_count;
            suppress_failover.store(
                other.suppress_failover.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
            runtime_policy = other.runtime_policy;
            device_mask = other.device_mask;
            qp_pool = other.qp_pool;
            request = other.request;
            public_length = other.public_length;
            staged_route = other.staged_route;
            staging = other.staging;
            staged_retried = other.staged_retried;
            cancel_requested = other.cancel_requested;
            status = other.status;
            staging_status.store(
                other.staging_status.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
            start_time = other.start_time;
            dispatch_time = other.dispatch_time;
            post_time = other.post_time;
            attempt_post_time = other.attempt_post_time;
            attempt_type = other.attempt_type;
            attempt_active = other.attempt_active;
#if TENT_METRICS_ENABLED
            logical_observability_active = other.logical_observability_active;
            attempt_observability_active = other.attempt_observability_active;
#endif
            failure_stage = other.failure_stage;
        }
        return *this;
    }

    TaskInfo& operator=(TaskInfo&& other) noexcept {
        if (this != &other) {
            type = other.type;
            sub_task_id = other.sub_task_id;
            derived = other.derived;
            physical_owner_task_id = other.physical_owner_task_id;
            xport_priority = other.xport_priority;
            failover_count = other.failover_count;
            metadata_refresh_retry_count = other.metadata_refresh_retry_count;
            suppress_failover.store(
                other.suppress_failover.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
            runtime_policy = other.runtime_policy;
            device_mask = other.device_mask;
            qp_pool = std::move(other.qp_pool);
            request = std::move(other.request);
            public_length = other.public_length;
            staged_route = std::move(other.staged_route);
            staging = other.staging;
            staged_retried = other.staged_retried;
            cancel_requested = other.cancel_requested;
            status = other.status;
            staging_status.store(
                other.staging_status.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
            start_time = other.start_time;
            dispatch_time = other.dispatch_time;
            post_time = other.post_time;
            attempt_post_time = other.attempt_post_time;
            attempt_type = other.attempt_type;
            attempt_active = other.attempt_active;
#if TENT_METRICS_ENABLED
            logical_observability_active = other.logical_observability_active;
            attempt_observability_active = other.attempt_observability_active;
#endif
            failure_stage = other.failure_stage;
        }
        return *this;
    }
};

class TransferEngineImpl {
    friend class ProxyManager;
    friend class TransferEngine;
    friend class ::mooncake::TransferEngineImplTestPeer;

   public:
    TransferEngineImpl();

    TransferEngineImpl(std::shared_ptr<Config> config,
                       bool config_loaded = true);

    ~TransferEngineImpl();

    Status getConfigReportJson(std::string& out) const;

    TransferEngineImpl(const TransferEngineImpl&) = delete;

    TransferEngineImpl& operator=(const TransferEngineImpl&) = delete;

   public:
    bool available() const { return available_; }

    // True when TCP is loaded and every other loaded transport is SHM or a
    // file transport (io_uring, GDS). Matches classic
    // MultiTransport::isTcpOnly, which ignores SHM and is true only when the
    // remaining map is exactly tcp.
    bool isTcpOnly() const {
        if (!available_) return false;
        bool saw_tcp = false;
        for (int i = 1; i < kSupportedTransportTypes; ++i) {
            if (!transport_list_[i]) continue;
            switch (static_cast<TransportType>(i)) {
                case TCP:
                    saw_tcp = true;
                    break;
                case SHM:
                case IOURING:
                case GDS:
                    break;
                default:
                    return false;
            }
        }
        return saw_tcp;
    }

    const std::string getSegmentName() const;

    const std::string getRpcServerAddress() const;

    uint16_t getRpcServerPort() const;

    // Local topology discovered (or loaded from custom matrix) at construct.
    std::shared_ptr<Topology> getLocalTopology() const;

   public:
    Status exportLocalSegment(std::string& shared_handle);

    Status importRemoteSegment(SegmentID& handle,
                               const std::string& shared_handle);

    Status openSegment(SegmentID& handle, const std::string& segment_name);

    Status closeSegment(SegmentID handle);

    Status getSegmentInfo(SegmentID handle, SegmentInfo& info);

   public:
    Status allocateLocalMemory(void** addr, size_t size,
                               Location location = kWildcardLocation);

    Status allocateLocalMemory(void** addr, size_t size, Location location,
                               bool internal);

    Status freeLocalMemory(void* addr);

    Status mapRemoteMemory(SegmentID peer, void* gva, size_t size,
                           TransportType type);

    Status unmapRemoteMemory(SegmentID peer, void* gva, TransportType type);

    // Caller must prevent new submissions while draining/freeing memory.
    Status quiesce();

    // Drain only what carries [addr, addr + length): submissions overlapping
    // the range are rejected, queued owners touching it are canceled, and only
    // the export transport is drained. quiesce() is permanent for TCP and
    // RDMA, so a live segment unmount must use this instead. The range stays
    // registered; the caller unregisters it afterwards.
    Status drainLocalMemoryRange(void* addr, size_t length);

    Status registerLocalMemory(void* addr, size_t size,
                               Permission permission = kGlobalReadWrite);

    Status registerLocalMemory(std::vector<void*> addr_list,
                               std::vector<size_t> size_list,
                               Permission permission = kGlobalReadWrite);

    Status unregisterLocalMemory(void* addr, size_t size = 0);

    Status unregisterLocalMemory(std::vector<void*> addr_list,
                                 std::vector<size_t> size_list = {});

    // advanced buffer allocate function
    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& options);

    // advanced buffer register function
    Status registerLocalMemory(std::vector<void*> addr_list,
                               std::vector<size_t> size_list,
                               MemoryOptions& options);

   public:
    BatchID allocateBatch(size_t batch_size);

    Status freeBatch(BatchID batch_id);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<Request>& request_list);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<Request>& request_list,
                          const Notification& notifi);

    Status cancelTransfer(BatchID batch_id, size_t task_id);

    // Tries every loaded notification transport in slot order. A transport
    // whose channel is unavailable (endpoint down, no notify QP) is skipped
    // for the next one, and when all are, the notification goes over the
    // control-plane RPC the peer answers bootstrap on. Any other error is
    // returned as is. notification/rpc_fallback=false restores the
    // first-transport-only behavior.
    Status sendNotification(SegmentID target_id, const Notification& notifi);

    // Drains every loaded notification transport plus the in-process queue,
    // so a notification lands with the caller no matter which path carried
    // it. Order is kept within one path only: in a poll, notifications that
    // took the RPC fallback come after the ones the notify QP carried.
    Status receiveNotification(std::vector<Notification>& notifi_list);

    Status probePeerAliveByID(SegmentID target_id);

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status);

    Status getTransferStatus(BatchID batch_id,
                             std::vector<TransferStatus>& status_list);

    Status getTransferStatus(BatchID batch_id, TransferStatus& overall_status);

    Status progressBatch(BatchID batch_id, TransferStatus& overall_status);

    Status getNicLoadStats(std::vector<NicLoadStats>& stats) const;

    Status waitTransferCompletion(BatchID batch_id);

    Status waitTransfer(BatchID batch_id,
                        std::vector<TransferStatus>* status_list = nullptr,
                        uint64_t timeout_ms = 0);

    Status waitBatchOnStream(BatchID batch_id, void* stream);

    Status submitAndWaitTransfer(const std::vector<Request>& request_list);

    uint64_t lockStageBuffer(const std::string& location);

    Status unlockStageBuffer(uint64_t addr);

    // Test-only hook: replace the transport in a given slot after construct().
    // Production code never calls this. Used by failover integration tests to
    // inject a FaultProxyTransport without bypassing resubmitTransferTask,
    // resolveTransport, or any other engine state. Not thread-safe with any
    // in-flight transfer on that slot.
    void swapTransportForTest(TransportType type,
                              std::shared_ptr<Transport> xport) {
        if (type >= 0 && type < (TransportType)kSupportedTransportTypes) {
            transport_list_[type] = std::move(xport);
        }
    }

    Status publishRuntimeConfigForTest(
        std::shared_ptr<const RuntimeConfigSnapshot> snapshot) {
        if (!snapshot) {
            return Status::InvalidArgument(
                "Runtime config snapshot must not be null" LOC_MARK);
        }
        // No gpu_wait guard is needed here: enable_runtime_queue is
        // bootstrap-only (see classifyConfigPath), so a runtime generation can
        // never carry it and deferred dispatch cannot be turned on after
        // construct() validated the sync mode against it.
        std::atomic_store_explicit(&runtime_config_snapshot_,
                                   std::move(snapshot),
                                   std::memory_order_release);
        return Status::OK();
    }

    // Test-only hook: how many batches are still alive. Lets a test assert
    // that a failed transfer released its batch rather than leaking it.
    size_t aliveBatchCountForTest() {
        size_t count = 0;
        for (auto& shard : batch_shards_) {
            std::lock_guard<std::recursive_mutex> lk(shard.mtx);
            count += shard.alive_batches.size();
        }
        return count;
    }

    // Test-only hook: how many undrained staging batches the ProxyManager
    // handed over for deferred teardown. Lets a regression test assert the
    // ownership-transfer path ran instead of freeing memory the transport
    // workers could still touch.
    size_t deferredStageTeardownBatchCountForTest() {
        std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
        return deferred_stage_teardown_.batches.size();
    }

    // Wake the optional event-driven progress worker for `batch_id`. No-op if
    // enable_progress_worker is false. Transport completion paths use this as
    // an idempotent "maybe ready" signal.
    void notifyBatchMaybeReady(BatchID batch_id,
                               bool poll_until_terminal = false);

    bool supportsParallelBatchSubmit(SegmentID peer) const;

   private:
    friend class ProgressWorker;

    // The outer TransferEngine freezes this resolver after creating its
    // BatchSubmitExecutor. Direct construction uses a local resolver.
    TransferEngineImpl(std::shared_ptr<Config> config, bool config_loaded,
                       ConfigResolver& resolver);
    void initialize(bool config_loaded, ConfigResolver& resolver);
    Status construct(ConfigResolver& resolver);

    Status deconstruct();

    Status setupLocalSegment();

    Status lazyFreeBatch();

    SelectionResult getTransportType(const Request& request,
                                     int transport_index = 0);

    // One selection pass behind getTransportType(). `allow_device_direct` lets
    // dma-buf-registered XPU or MLU buffers route directly over RDMA (see
    // deviceDirectRdmaReady); when false device buffers are host-staged for the
    // network transports. `allow_local_ipc` additionally offers XPU or MLU,
    // unstaged, for a same-host peer buffer that may be IPC-mapped. The
    // mapping is made only if that transport is selected, and the
    // pass is redone without IPC if that fails. `device_direct`, if given,
    // reports whether this pass planned the network transports unstaged, so
    // the caller can retry staged when it yields no transport.
    SelectionResult planTransport(const Request& request, int transport_index,
                                  bool allow_device_direct,
                                  bool allow_local_ipc, bool* device_direct);

    std::vector<TransportType> getSupportedTransports(
        TransportType request_type);

    Status deregisterRemovedBuffer(BufferDesc& desc);

    Status resubmitTransferTask(Batch* batch, size_t task_id);

    // Submit-stage failover: recover a task whose synchronous
    // submitTransferTasks() failed by walking the remaining candidate
    // transports (bounded by the task's pinned limit), mirroring the poll-time
    // failover in updateTaskStatusAfterPoll. Returns true when the task is
    // PENDING again on a fallback transport; otherwise the task is
    // terminally FAILED with task.type left at the last attempted transport
    // so failure metrics attribute to a real transport instead of UNSPEC.
    bool attemptSubmitStageFailover(Batch* batch, size_t task_id);

    Status retainBatch(BatchID batch_id, Batch*& batch);

    Status releaseBatch(Batch* batch);

    // Called by ProxyManager when its shutdown drain deadline expires: takes
    // ownership of the batches (and the local stage buffers they target) that
    // never reached a terminal state, detaching them from batch_set_ /
    // alive_batches_ so deconstruct() does not hand their SubBatch/Slice
    // objects back to the Slab while transport workers may still complete
    // them. Released only after the transports quiesce.
    struct DeferredStageTeardown;

    void adoptDeferredStageTeardown(DeferredStageTeardown&& deferred);

    class BatchRef;

    struct PreparedSubmit;
    struct SubmitRoutes;

    Status submitTransferRequiringPostSubmitCancellation(
        BatchID batch_id, const std::vector<Request>& request_list);

    Status submitTransfer(
        BatchID batch_id, const std::vector<Request>& request_list,
        const Notification* notifi, QueueOwnerKind owner_kind,
        bool require_post_submit_cancellation = false,
        std::shared_ptr<const StagedRoute> staged_route = nullptr);

    // Pass `staged_route` for the host-to-host hops of a staged request.
    Status submitStagingTransfer(
        BatchID batch_id, const std::vector<Request>& request_list,
        std::shared_ptr<const StagedRoute> staged_route = nullptr);

    Status enqueuePreparedSubmit(Batch* batch, const PreparedSubmit& prepared,
                                 QueueOwnerKind owner_kind);

    bool shouldQueueSubmit(const PreparedSubmit& prepared,
                           QueueOwnerKind owner_kind) const;

    Status prepareSubmit(
        Batch* batch, const std::vector<Request>& request_list,
        PreparedSubmit& prepared,
        const std::unordered_set<SegmentID>& unreachable,
        bool require_post_submit_cancellation = false,
        std::shared_ptr<const StagedRoute> staged_route = nullptr);

    Status commitPreparedSubmit(
        Batch* batch, const PreparedSubmit& prepared, QueueOwnerKind owner_kind,
        const std::vector<Request>* original_requests = nullptr);

    void startPreparedSubmit(PreparedSubmit& prepared,
                             bool require_post_submit_cancellation);

    // Merges the list into `merged`, or returns true when it goes through
    // unmerged (public task i is then its own merged request and `merged` is
    // left empty).
    bool mergeForSubmit(const std::vector<Request>& request_list,
                        const std::unordered_set<SegmentID>& unreachable,
                        MergeResult& merged, SubmitRoutes& routes);

    // `staged_route` routes a staged request's host-to-host hop.
    Status addPreparedOwner(
        PreparedSubmit& prepared, const Request& request,
        const std::unordered_set<SegmentID>& unreachable, SubmitRoutes& routes,
        size_t public_idx,
        const std::shared_ptr<const StagedRoute>& staged_route = nullptr);

    bool shouldSubmitInSegments(const std::vector<Request>& request_list,
                                QueueOwnerKind owner_kind,
                                bool require_post_submit_cancellation) const;

    Status submitInSegments(Batch* batch,
                            const std::vector<Request>& request_list,
                            const std::unordered_set<SegmentID>& unreachable,
                            QueueOwnerKind owner_kind);

    // submitInSegments() for a list already in merge order; see the
    // definition.
    Status submitMergeOrderedInSegments(
        Batch* batch, const std::vector<Request>& request_list,
        const std::unordered_set<SegmentID>& unreachable,
        QueueOwnerKind owner_kind, PreparedSubmit& segment,
        size_t start_task_id);

    // Submits requests [begin, end), none of which merges, straight from the
    // caller's list. routes.boundaries[first_boundary] belongs to `begin`.
    // False, with nothing published, if one of them needs the general path.
    bool submitUnmergedSegment(Batch* batch,
                               const std::vector<Request>& request_list,
                               size_t begin, size_t end, size_t first_boundary,
                               const std::unordered_set<SegmentID>& unreachable,
                               QueueOwnerKind owner_kind,
                               PreparedSubmit& segment, SubmitRoutes& routes);

    void attachProgressNotifier(Batch* batch, Transport::SubBatchRef sub_batch);

    uint64_t nextBatchToken();

    Status refillDispatchWindow();

    Status progressRuntimeQueue();

    bool hasActiveRuntimeQueue();

    void notifyRuntimeQueueReady();

    Status dispatchQueuedOwner(QueueOwnerId owner_id);

    Status markQueuedOwnerSubmitted(QueueOwnerId owner_id);

    Status finishQueuedOwner(QueueOwnerId owner_id,
                             TransferStatusEnum terminal_status);

    // An owner the queue dropped at pick time: terminal on the queue side
    // already, so only the impl's record and the batch's task statuses are
    // left to settle. It never entered the dispatch window.
    Status finishDroppedOwner(QueueOwnerId owner_id);

    // Every queue owner of `batch`, dispatched or not, is finished with
    // `terminal_status` so the dispatch window and the queue's byte accounting
    // give back what the batch held. For a batch that is leaving the normal
    // lifecycle (deferred staging teardown, quarantine): nothing will poll it
    // to a terminal state any more.
    Status detachQueuedOwnersOfBatch(Batch* batch,
                                     TransferStatusEnum terminal_status);

    Status cancelQueuedOwner(QueueOwnerId owner_id);

    // Cancels the batch's owners that are still waiting in the admission queue
    // and does not refill the dispatch window per owner: a refill in the middle
    // of this loop could start another owner of the same batch. Owners that are
    // already in the dispatch window are left for the caller to cancel in
    // flight.
    Status cancelQueuedOwners(BatchID batch_id);

    // Stop failover even when a transport can only drain posted work.
    Status cancelBatch(BatchID batch_id);

    // Caller holds the progress lock and handles any merged aliases.
    Status cancelOwnerTask(Batch& batch, TaskInfo& owner);

    // One node per bounded waitTransfer, living on that call's stack. Refill
    // walks bounded_waits_ instead of every queued owner. The node stays
    // linked until its own wait returns.
    struct BoundedWait {
        BoundedWait* next = nullptr;
        BatchID batch_id = 0;
        std::chrono::steady_clock::time_point deadline{};
        bool linked = false;

        BoundedWait() = default;
        BoundedWait(const BoundedWait&) = delete;
        BoundedWait& operator=(const BoundedWait&) = delete;
    };

    void linkBoundedWait(BoundedWait& wait);
    void unlinkBoundedWait(BoundedWait& wait);

    Status retireQueueForBatch(Batch* batch);

    Status pollTaskStatus(Batch* batch, size_t task_id,
                          TransferStatus& task_status);

    void updateTaskStatusAfterPoll(Batch* batch, size_t task_id,
                                   TransferStatus& task_status,
                                   bool allow_failover);

    Status getBatchStatus(BatchID batch_id, TransferStatus& overall_status,
                          bool force_failover);

    SelectionResult resolveTransport(const Request& req, int transport_index,
                                     bool invalidate_on_fail = true,
                                     bool* invalidated = nullptr);

    // For a staged hop: the staged request's route at index 0, then its next
    // candidates. Otherwise resolveTransport(req, transport_index).
    SelectionResult resolveRoute(const Request& req, const StagedRoute* staged,
                                 int transport_index,
                                 bool* invalidated = nullptr);

    // Null when the hops route by themselves.
    static std::shared_ptr<const StagedRoute> hopRoute(
        const SelectionResult& route, const Request& request);

    bool batchSuppressesFailover(BatchID batch_id);

    // Verify that req.transport_hint is usable for this request
    Status validateTransportHint(const Request& req, size_t request_index);

    // False when req carries a producer_event that the route (a concrete
    // transport, or a staged route) would not order the copy after.
    bool producerEventHonored(const Request& req, TransportType type,
                              bool staging) const;

    Status loadTransports(const TransportConfig& config);

    // Control-plane delivery used by sendNotification() once every loaded
    // notification transport has reported its channel unavailable. Same
    // wire path as TcpTransport::sendNotification().
    Status sendNotificationViaRpc(SegmentID target_id,
                                  const Notification& notifi);

    void findStagingPolicy(const Request& req, std::vector<std::string>& policy,
                           bool allow_device_direct = true);

    // True when a request touching XPU or MLU memory can go over RDMA without
    // host staging: the RDMA transport advertises the device capability the
    // memory-type pair needs, and every buffer involved was registered on RDMA
    // (a device buffer only carries RDMA when its dma-buf registration
    // succeeded). `remote_entry` is the remote buffer the request targets.
    bool deviceDirectRdmaReady(const Request& req,
                               const BufferDesc* remote_entry,
                               MemoryType local_mtype, MemoryType remote_mtype);

    // True when the XPU buffer `remote_entry` of segment `desc` is on this
    // host and publishes a Level Zero IPC handle XpuTransport may map, so
    // XPU can be offered for the request. Does not import; always false
    // without USE_XPU.
    bool xpuIpcCandidate(const Request& req, const SegmentDesc* desc,
                         const BufferDesc* remote_entry);

    // True when the XPU buffer `remote_entry` of same-host segment `desc` is
    // mapped into this process by XpuTransport (Level Zero IPC), so the
    // request can run as a local PCIe P2P copy instead of RDMA or staging.
    // Imports on first use; always false without USE_XPU.
    bool xpuIpcReady(const Request& req, const SegmentDesc* desc,
                     const BufferDesc* remote_entry);

    bool mluIpcCandidate(const Request& req, const SegmentDesc* desc,
                         const BufferDesc* remote_entry);
    bool mluIpcReady(const Request& req, const SegmentDesc* desc,
                     const BufferDesc* remote_entry);

    Status maybeFireSubmitHooks(Batch* batch, bool check = true);

    void addSubmitHook(Batch* batch, size_t start_task_id,
                       const std::vector<Request>& request_list,
                       const Notification& notifi);

    void recordTaskCompletionMetrics(TaskInfo& task,
                                     TransferStatusEnum prev_status,
                                     TransferStatusEnum new_status);

    void startLogicalRequestObservability(TaskInfo& task);

    void startTransportAttempt(TaskInfo& task, TransportType type,
                               std::chrono::steady_clock::time_point post_time);

    void finishTransportAttempt(TaskInfo& task, TransferStatusEnum status,
                                std::chrono::steady_clock::time_point end_time);

   private:
    // True when [base, base + size) asked for a remote export (or carries a
    // retry marker from one). Caller holds strict_memory_mutex_.
    bool requiresStagedCleanup(uint64_t base, size_t size) const;

    // True when any active export or pending cleanup marker overlaps
    // [base, base + size). A registration of a subrange still pins the whole
    // allocation, so freeLocalMemory() must probe for overlap, not coverage.
    // Caller holds strict_memory_mutex_.
    bool overlapsStrictRegistration(uint64_t base, size_t size) const;

    struct DrainingRange {
        uint64_t base{0};
        uint64_t end{0};
    };

    // Publishes [base, end) so submitTransfer() rejects overlapping requests,
    // and withdraws it on destruction. A live unmount keeps one alive across
    // the drain and the removal: ending the publication before the range was
    // actually removed would let a submission slip into the gap.
    class DrainBarrier {
       public:
        DrainBarrier(TransferEngineImpl* engine, uint64_t base, uint64_t end);
        ~DrainBarrier();
        DrainBarrier(const DrainBarrier&) = delete;
        DrainBarrier& operator=(const DrainBarrier&) = delete;

       private:
        TransferEngineImpl* engine_;
        DrainingRange range_;
    };

    // Cancels queued work touching [base, end) and drains the export
    // transport. The caller published the range through DrainBarrier.
    Status drainPublishedRange(uint64_t base, uint64_t end);

    // Caller holds drain_gate_ (shared) or is the draining thread.
    bool overlapsDrainingRange(uint64_t base, size_t length) const;

    // Rejects a submission that touches a range being drained.
    // Caller holds drain_gate_ (shared).
    Status rejectDrainingRequests(
        const std::vector<Request>& request_list) const;

    std::recursive_mutex strict_memory_mutex_;
    // Unpublished registration failures retain their transport identity here.
    // Failed tracked removals are restored and retried by SegmentTracker.
    std::unordered_map<uint64_t, BufferDesc> pending_mnnvl_unregister_;
    std::unordered_set<uint64_t> pending_mnnvl_metadata_;

    // Serializes a scoped drain against the commit of a submission:
    // submitTransfer takes the shared side around enqueue/commit only, and a
    // drain takes it exclusively to publish its range. Everything committed
    // earlier has reached its transport by then, and everything later is
    // rejected. Order: strict_memory_mutex_ | stage_buffers_mutex_ ->
    // drain_gate_ (exclusive); progress_mutex_ | batch shard -> drain_gate_
    // (shared). Nothing may be acquired while the exclusive side is held, and
    // a submitter must not reach an exclusive acquirer (register, unregister,
    // free) while it holds the shared side.
    std::shared_mutex drain_gate_;
    std::vector<DrainingRange> draining_ranges_;

    struct AllocatedMemory {
        void* addr;
        size_t size;
        Transport* transport;
        MemoryOptions options;
    };

    // Staging resources that ProxyManager could not drain before its shutdown
    // deadline. Their slices may still be written by transport workers, so
    // nothing here may be freed before transport_list_ is reset (which joins
    // the workers and drains the completion queues).
    struct DeferredStageTeardown {
        struct StageBuffers {
            std::string location;
            void* chunks{nullptr};
            std::atomic_flag* bitmap{nullptr};
        };
        std::vector<BatchID> batches;
        std::vector<StageBuffers> stage_buffers;
        bool empty() const { return batches.empty() && stage_buffers.empty(); }
    };

    struct RuntimeQueueConfig {
        bool enabled{false};
        QueueLimits limits{};
        size_t max_dispatch_owners{0};
        size_t max_dispatch_bytes{0};
        std::chrono::microseconds progress_fallback_interval{50000};
    };

    struct QueuedOwnerState {
        Batch* batch{nullptr};
        size_t owner_task_id{0};
        std::vector<size_t> public_task_ids;
        size_t byte_charge{0};
        bool in_dispatch_window{false};
        bool unreachable{false};
    };

   private:
    std::shared_ptr<Config> conf_;
    BatchSubmitExecutor::Config batch_submit_config_;
    std::string config_report_;
    HpTcpTransportConfig hp_tcp_transport_config_;
    MnnvlConfig mnnvl_config_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<Topology> topology_;
    std::unique_ptr<TransportSelector> transport_selector_;
    bool available_{false};

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transport_list_;
    std::unique_ptr<SegmentTracker> local_segment_tracker_;

    std::vector<AllocatedMemory> allocated_memory_;
    std::mutex mutex_;

    // Self-targeted notifications (target == LOCAL_SEGMENT_ID) are delivered
    // in-process rather than through a transport; see sendNotification().
    std::mutex local_notifi_mutex_;
    std::vector<Notification> local_notifi_list_;

    std::string hostname_;
    uint16_t port_{0};
    bool ipv6_{false};
    std::string local_segment_name_;

    std::unique_ptr<ProxyManager> staging_proxy_;
    bool merge_requests_{true};
    // About how many requests a segment holds when a direct-mode submit is
    // split so that the first segment reaches the transport before the rest
    // is prepared; 0 submits every request list in one piece
    // ("submit_segment_size").
    size_t submit_segment_size_{1024};
    std::shared_ptr<const RuntimeConfigSnapshot> runtime_config_snapshot_;
    bool notify_rpc_fallback_{true};
    bool enable_progress_worker_{false};
    RuntimeQueueConfig runtime_queue_config_;
    std::unique_ptr<LocalTransferAdmissionQueue> runtime_queue_;
    std::unordered_map<QueueOwnerId, QueuedOwnerState> queued_owners_;
    size_t dispatch_inflight_owners_{0};
    size_t dispatch_inflight_bytes_{0};
    uint64_t next_batch_token_{1};

    // Serializes engine-global progress: runtime queue, lazyFreeBatch
    // freelist, and ProgressWorker. Recursive because freeBatch ->
    // lazyFreeBatch -> getTransferStatus can re-enter. See issue #2116.
    std::recursive_mutex progress_mutex_;
    // Stack nodes of in-flight bounded waits. Guarded by progress_mutex_.
    // Null unless some waitTransfer has a finite deadline, so refill skips
    // the expiry check on the poll hot path.
    BoundedWait* bounded_waits_ = nullptr;
    // Guarded by progress_mutex_. Emptied (abandoned on purpose) at the end of
    // deconstruct(), after the transports have been destroyed.
    DeferredStageTeardown deferred_stage_teardown_;
    std::unique_ptr<ProgressWorker> progress_worker_;

    // Per-batch hot paths (submit / poll / free / retain) lock only the shard
    // for that BatchID instead of progress_mutex_, so N threads polling N
    // independent batches do not serialize.
    //
    // Exception: enable_runtime_queue=true keeps those paths on
    // progress_mutex_ because queued_owners_ / dispatch window /
    // bounded_waits_ are engine-global. The runtime queue is off by default.
    //
    // The batch registry (alive / active membership) lives INSIDE the same
    // shard: membership changes and lookups are O(1) set ops taken while
    // already holding the shard lock, so no separate global registry lock
    // sits on the poll/alloc/free hot path.
    //
    // Lock order (never reversed):
    //   progress_mutex_ -> shard
    // With the runtime queue enabled, hot paths hold progress_mutex_ and
    // take the shard only for membership ops:
    //   progress_mutex_ -> shard (membership only)
    static constexpr size_t kBatchLockShards = 64;
    struct BatchShard {
        std::recursive_mutex mtx;
        std::unordered_set<Batch*> active_batches;
        std::unordered_set<BatchID> alive_batches;
    };
    BatchShard& batchShard(BatchID batch_id) {
        // Batches come from a slab in sizeof(Batch) steps, so the low address
        // bits take only a few values. Mix all bits (MurmurHash3 fmix64) so
        // batches spread over every shard.
        uint64_t key = batch_id;
        key ^= key >> 33;
        key *= 0xff51afd7ed558ccdULL;
        key ^= key >> 33;
        key *= 0xc4ceb9fe1a85ec53ULL;
        key ^= key >> 33;
        return batch_shards_[key % kBatchLockShards];
    }
    std::recursive_mutex& batchShardMutex(BatchID batch_id) {
        return batchShard(batch_id).mtx;
    }
    std::recursive_mutex& progressLockFor(BatchID batch_id) {
        if (runtime_queue_config_.enabled) return progress_mutex_;
        return batchShardMutex(batch_id);
    }
    // Caller must hold progressLockFor(batch_id). In default mode that is
    // the shard itself, so the membership check is a lock-free read under
    // an already-held lock. In queue mode the caller holds progress_mutex_
    // and we take the shard briefly (progress -> shard order is allowed).
    bool isBatchAlive(BatchID batch_id) {
        BatchShard& shard = batchShard(batch_id);
        if (runtime_queue_config_.enabled) {
            std::lock_guard<std::recursive_mutex> lk(shard.mtx);
            return shard.alive_batches.count(batch_id) != 0;
        }
        return shard.alive_batches.count(batch_id) != 0;
    }
    std::array<BatchShard, kBatchLockShards> batch_shards_;
    // Deferred-free queue, guarded by progress_mutex_. Only used when the
    // fast path cannot free inline (tasks still in flight, runtime refs,
    // or runtime queue enabled).
    std::vector<Batch*> batch_freelist_;
};
}  // namespace tent
}  // namespace mooncake

#endif
