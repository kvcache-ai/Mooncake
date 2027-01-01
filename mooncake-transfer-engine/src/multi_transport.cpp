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

#include "multi_transport.h"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <sstream>
#include <string>
#include <thread>
#include <typeinfo>
#include <unordered_set>
#ifdef __linux__
#include <sys/eventfd.h>
#include <unistd.h>
#endif

#include "config.h"
#include "multi_transport_locality.h"
#ifdef WITH_METRICS
#include "transfer_engine_metrics.h"
#endif
#include "transport/rdma_transport/rdma_slice_pool.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_twosided/rdma_twosided_transport.h"
#ifdef USE_BAREX
#include "transport/barex_transport/barex_transport.h"
#endif
#ifdef USE_TCP
#include "transport/tcp_transport/tcp_transport.h"
#endif
#include "transport/transport.h"
#ifdef USE_NVMEOF
#include "transport/nvmeof_transport/nvmeof_transport.h"
#endif
#ifdef USE_NCCL_HOST
#include "transport/nccl_transport/nccl_transport.h"
#endif
#ifdef USE_ASCEND_DIRECT
#include "transport/ascend_transport/ascend_direct_transport/ascend_direct_transport.h"
#endif
#ifdef USE_ASCEND_HETEROGENEOUS
#include "transport/ascend_transport/heterogeneous_rdma_transport.h"
#endif
#ifdef USE_INTRA_NVLINK
#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"
#endif
#ifdef USE_HIP
#include "transport/hip_transport/hip_transport.h"
#endif
#ifdef USE_HYLINK
#include "transport/hylink_transport/hylink_transport.h"
#endif
#ifdef USE_MACA
#include "transport/maca_transport/maca_transport.h"
#endif
#ifdef USE_MUSA
#include "transport/musa_transport/musa_transport.h"
#endif
#ifdef USE_MNNVL
#include "transport/nvlink_transport/nvlink_transport.h"
#endif
#ifdef USE_CXL
#include "transport/cxl_transport/cxl_transport.h"
#endif
#include "transport/shm_transport/shm_transport.h"
#ifdef USE_UBSHMEM
#include "transport/ascend_transport/ubshmem_transport/ubshmem_transport.h"
#endif
#ifdef USE_FLAGCX
#include "transport/flagcx_transport/flagcx_transport.h"
#endif
#ifdef USE_EFA
#include "transport/efa_transport/efa_transport.h"
#endif
#ifdef USE_CXI
#include "transport/cxi_transport/cxi_transport.h"
#endif
#ifdef USE_SUNRISE
#include "transport/sunrise_link_transport/sunrise_link_transport.h"
#endif
#ifdef USE_UB
#include "transport/kunpeng_transport/ub_transport.h"
#endif

#include <cassert>

namespace mooncake {
namespace {
// RdmaTransport::submitTransferTask() seals every submitted task itself,
// letting MultiTransport skip redundant per-task unseal/seal passes without
// extending Transport's public vtable. Match exact types so a future subclass
// overriding submitTransferTask() keeps the default unseal/seal bracketing.
bool isClassicRdma(Transport* transport) {
    if (transport == nullptr) return false;
    const auto& ti = typeid(*transport);
    return ti == typeid(RdmaTransport) || ti == typeid(RdmaTwoSidedTransport);
}

#ifdef USE_ASCEND_DIRECT
bool isAscendDirect(Transport* transport) {
    if (transport == nullptr) return false;
    return typeid(*transport) == typeid(AscendDirectTransport);
}
#endif
}  // namespace

MultiTransport::MultiTransport(std::shared_ptr<TransferMetadata> metadata,
                               std::string& local_server_name)
    : metadata_(metadata), local_server_name_(local_server_name) {
    completion_stub_ = new CompletionRecord;
    completion_tail_ = completion_stub_;
    completion_head_.store(completion_stub_, std::memory_order_relaxed);
#ifdef __linux__
    // Counter mode, not EFD_SEMAPHORE. Drain reads the sum once.
    completion_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (completion_fd_ < 0) {
        LOG(WARNING) << "completion eventfd failed: errno " << errno;
    }
#endif
}

MultiTransport::~MultiTransport() {
    {
        std::lock_guard<std::mutex> guard(deferred_cleanup_mutex_);
        stop_deferred_cleanup_ = true;
    }
    deferred_cleanup_cv_.notify_one();
    if (deferred_cleanup_thread_.joinable()) {
        deferred_cleanup_thread_.join();
    }
    // Joining transports first stops CQ threads before the completion queue
    // is destroyed, so a last callback cannot push onto a freed list.
    transport_map_.clear();
    BatchCompletion leftover;
    while (popCompletion(leftover)) {
    }
    // pop leaves the newest node as the tail. It is not inside a batch.
    if (completion_tail_ != nullptr && completion_tail_ != completion_stub_) {
        CompletionRecord::release(completion_tail_);
    }
    delete completion_stub_;
    completion_stub_ = nullptr;
    completion_tail_ = nullptr;
    completion_head_.store(nullptr, std::memory_order_relaxed);
#ifdef __linux__
    if (completion_fd_ >= 0) {
        const uint64_t one = 1;
        // close() alone does not reliably wake a poll/epoll already blocked
        // on this fd or on a dup. The counter write is the shutdown wake.
        const ssize_t n = ::write(completion_fd_, &one, sizeof(one));
        (void)n;
        ::close(completion_fd_);
        completion_fd_ = -1;
    }
#endif
}

MultiTransport::BatchID MultiTransport::allocateBatchID(size_t batch_size) {
    auto batch_desc = new BatchDesc();
    if (!batch_desc) return ERR_MEMORY;
    batch_desc->id = BatchID(batch_desc);
    batch_desc->batch_size = batch_size;
    batch_desc->task_list.reserve(batch_size);
    batch_desc->context = NULL;
    // terminal_notify is installed in enableBatchCompletionNotification.
    // Non-opted-in batches never hook the wake (RFC #5164).
#ifdef CONFIG_USE_BATCH_DESC_SET
    batch_desc_lock_.lock();
    batch_desc_set_[batch_desc->id] = batch_desc;
    batch_desc_lock_.unlock();
#endif
    return batch_desc->id;
}

namespace {
// A terminal transfer status becomes visible to pollers before the CQ thread
// drops its CompletionCallbackPin (see Slice::markSuccess in transport.h), so
// an eager freeBatchID() can observe "still busy" for a microsecond-scale
// window. Owner-push gather reads free the batch the moment the status turns
// terminal, which made that race show up as a burst of "Batch ... is still
// busy; cleanup has been deferred" warnings after every transport hiccup.
// Wait the pin out briefly so the deferred path stays reserved for batches
// that are genuinely still in flight.
std::chrono::microseconds batchFreeGraceWindow() {
    constexpr auto kDefaultGrace = std::chrono::microseconds(100);
    constexpr long long kMaxGraceUs = 1'000'000;
    const char* raw = std::getenv("MC_BATCH_FREE_GRACE_US");
    if (raw == nullptr || *raw == '\0') return kDefaultGrace;
    char* end = nullptr;
    errno = 0;
    const long long value = std::strtoll(raw, &end, 10);
    if (errno != 0 || end == raw || *end != '\0' || value < 0 ||
        value > kMaxGraceUs) {
        return kDefaultGrace;
    }
    return std::chrono::microseconds(value);
}
}  // namespace

Status MultiTransport::freeBatchID(BatchID batch_id) {
    return freeBatchID(batch_id, std::function<void()>());
}

Status MultiTransport::freeBatchID(BatchID batch_id,
                                   const std::function<void()>& before_delete) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    {
        std::lock_guard<std::mutex> guard(deferred_cleanup_mutex_);
        if (deferred_cleanup_batches_.count(batch_id) != 0) {
            return Status::BatchCleanupDeferred(
                "BatchID is invalid because cleanup has already been "
                "deferred");
        }
    }

    bool pin_pending = false;
    Status status = tryFreeBatchID(batch_id, before_delete, &pin_pending);
    if (status.IsBatchBusy() && pin_pending) {
        // Every task already published a terminal status; only the CQ
        // thread's CompletionCallbackPin is still unwinding. The pin is
        // dropped a few instructions after the terminal publish (one
        // eventfd write), so watching the counter for a bounded grace is
        // far cheaper than re-walking the task list, and it keeps the
        // batch off the deferred-cleanup path entirely.
        const auto grace = batchFreeGraceWindow();
        const auto deadline = std::chrono::steady_clock::now() + grace;
        auto& batch_desc = Transport::toBatchDesc(batch_id);
        while (batch_desc.active_completion_callbacks.load(
                   std::memory_order_acquire) != 0 &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        if (batch_desc.active_completion_callbacks.load(
                std::memory_order_acquire) == 0) {
            status = tryFreeBatchID(batch_id, before_delete, &pin_pending);
            if (status.ok()) recordBatchFreeGraceRecovered();
        }
    }
    if (!status.IsBatchBusy()) {
        return status;
    }

    std::lock_guard<std::mutex> guard(deferred_cleanup_mutex_);
    if (deferred_cleanup_batches_.count(batch_id) != 0) {
        return Status::BatchCleanupDeferred(
            "BatchID is invalid because cleanup has already been deferred");
    }

    // The handle is already invalid for the caller. A later publish must
    // not deliver this id. The descriptor stays until it is not busy.
    suppressCompletion(&Transport::toBatchDesc(batch_id));
    deferred_cleanup_batches_.emplace(batch_id, before_delete);
    if (!deferred_cleanup_thread_.joinable()) {
        // Start the cleanup worker lazily after taking ownership of a busy
        // batch. BatchCleanupDeferred tells callers that in-flight transport
        // work may still own buffers but the batch handle is already invalid.
        deferred_cleanup_thread_ =
            std::thread(&MultiTransport::deferredCleanupLoop, this);
    }
    deferred_cleanup_cv_.notify_one();
    recordBatchFreeDeferred(pin_pending);
    if (pin_pending) {
        // Expected on the owner-push path when a completion callback is
        // unusually slow to unwind (preemption, CPU oversubscription). Keep it
        // off the default log level: one line per completion race at WARNING
        // is what flooded the customer logs.
        VLOG(1) << "Batch " << batch_id
                << " is terminal but its completion pin is still pending; "
                   "cleanup has been deferred";
    } else {
        // A task is genuinely still in flight: the caller freed the batch
        // before its transfers drained. Surface it, but rate-limit so a burst
        // of timeouts cannot flood the log.
        LOG_EVERY_N(WARNING, 100)
            << "Batch " << batch_id
            << " is still busy (task in flight); cleanup has been deferred ["
            << google::COUNTER << "]";
    }
    return Status::BatchCleanupDeferred(
        "BatchID is invalid because cleanup has been deferred");
}

Status MultiTransport::cancelBatch(BatchID batch_id) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch = Transport::toBatchDesc(batch_id);
    batch.markCancelled();
    // A mixed batch can also have tasks on transports that ignore cancellation.
    std::unordered_set<RdmaTransport*> transports;
    for (const auto& task : batch.task_list) {
        if (isClassicRdma(task.transport_))
            transports.insert(static_cast<RdmaTransport*>(task.transport_));
    }
    for (auto* transport : transports) transport->synchronizePosts();
    return Status::OK();
}

Status MultiTransport::tryFreeBatchID(
    BatchID batch_id, const std::function<void()>& before_delete,
    bool* pin_pending) {
    if (pin_pending) *pin_pending = false;
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    bool busy = false;
    for (size_t task_id = 0; task_id < task_count; task_id++) {
        auto& task = batch_desc.task_list[task_id];
        if (__atomic_load_n(&task.is_finished, __ATOMIC_ACQUIRE)) {
            // Event-driven completion can finish a task without a poll
            // (e.g. mooncake-store waits on completion_cv, then frees the
            // batch).
            if (metricsEnabled()) recordFinishedTask(task);
            continue;
        }
        if (!batch_desc.prepared && task.slice_count == 0) {
            task.is_finished = true;
            continue;
        }
        TransferStatus status;
        Status query_status = getTransferStatus(batch_id, task_id, status);
        if (!query_status.ok()) {
            // A dropped prepared handle still owns the request descriptors.
            // Retain them while the transport cannot prove physical drainage.
            if (batch_desc.prepared)
                return Status::BatchBusy(
                    "Prepared batch status is unavailable");
            return query_status;
        }
        // A terminal transfer status only means the task published completion;
        // the completion callback may still be unwinding while holding raw
        // BatchDesc access. Keep the batch alive until the explicit quiescence
        // counter reaches zero below.
        if (status.s != Transport::TransferStatusEnum::COMPLETED &&
            status.s != Transport::TransferStatusEnum::FAILED) {
            busy = true;
            // With metrics, keep going so finished tasks behind a busy one
            // are still recorded.
            if (!metricsEnabled()) break;
        }
    }
    if (busy) {
        return Status::BatchBusy(
            "BatchID cannot be freed until all tasks are done");
    }
    // A terminal status is visible to pollers before CompletionCallbackPin
    // drops: the eventfd latch publish still runs under that pin. Report it
    // through `pin_pending` so freeBatchID can wait the pin out briefly; do
    // not spin here, because the deferred-cleanup loop calls this while
    // holding deferred_cleanup_mutex_.
    if (batch_desc.active_completion_callbacks.load(
            std::memory_order_acquire) != 0) {
        if (pin_pending) *pin_pending = true;
        return Status::BatchBusy(
            "BatchID cannot be freed until completion callbacks are "
            "quiescent");
    }
    // The queue holds its own nodes, so the descriptor can be deleted once
    // no callback is still inside it. suppressCompletion keeps a published
    // id out of a later drain.
    if (batch_desc.event_enabled) suppressCompletion(&batch_desc);
    if (before_delete) before_delete();
    // Recycle RDMA and Ascend slices/slice_list buffers into internal pools
    // before ~TransferTask() runs, keeping Transport::ThreadLocalSliceCache
    // and TransferTask layout in public transport.h untouched.
    Transport* last_transport = nullptr;
    bool last_is_rdma = false;
    RdmaSlicePool* rdma_pool = nullptr;
#ifdef USE_ASCEND_DIRECT
    bool last_is_ascend = false;
    AscendSlicePool* ascend_pool = nullptr;
#endif
    for (auto& task : batch_desc.task_list) {
        if (task.slice_list.empty()) continue;
        if (task.transport_ != last_transport) {
            last_transport = task.transport_;
            last_is_rdma = isClassicRdma(last_transport);
            if (last_is_rdma && rdma_pool == nullptr) {
                rdma_pool = &RdmaSlicePool::get();
            }
#ifdef USE_ASCEND_DIRECT
            last_is_ascend = !last_is_rdma && isAscendDirect(last_transport);
            if (last_is_ascend && ascend_pool == nullptr) {
                ascend_pool = &AscendSlicePool::get();
            }
#endif
        }
        if (last_is_rdma) {
            for (auto* slice : task.slice_list) rdma_pool->deallocate(slice);
            rdma_pool->recycleSliceList(task.slice_list);
        }
#ifdef USE_ASCEND_DIRECT
        else if (last_is_ascend) {
            auto& slice_cache = Transport::getSliceCache();
            for (auto* slice : task.slice_list) slice_cache.deallocate(slice);
            ascend_pool->recycleSliceList(task.slice_list);
        }
#endif
    }
    delete &batch_desc;
#ifdef CONFIG_USE_BATCH_DESC_SET
    RWSpinlock::WriteGuard guard(batch_desc_lock_);
    batch_desc_set_.erase(batch_id);
#endif
    return Status::OK();
}

void MultiTransport::suppressCompletion(BatchDesc* batch) {
    if (batch == nullptr || !batch->event_enabled) return;
    uint32_t expected = BatchDesc::kCompletionIdle;
    if (batch->completion_queue_state.compare_exchange_strong(
            expected, BatchDesc::kCompletionSuppressed,
            std::memory_order_acq_rel, std::memory_order_acquire) ||
        expected == BatchDesc::kCompletionSuppressed) {
        return;
    }
    // Publish won. The pointer is stored before the callback drops its
    // pin, so a free that already observed pin == 0 does not wait. A free
    // that raced the callback waits until that store is visible. A second
    // suppress (the deferred free after the busy path) must see
    // kCompletionSuppressed once the pointer has been claimed.
    CompletionRecord* record = nullptr;
    while ((record = batch->completion_record.exchange(
                nullptr, std::memory_order_acq_rel)) == nullptr) {
        if (batch->completion_queue_state.load(std::memory_order_acquire) !=
            BatchDesc::kCompletionQueued) {
            return;
        }
    }
    // Open means drain has not copied the id. Suppressed makes that copy
    // lose the claim. Delivered means the id is already out; deleting the
    // descriptor does not change the record the queue still owns.
    record->suppress();
    batch->completion_queue_state.store(BatchDesc::kCompletionSuppressed,
                                        std::memory_order_release);
    CompletionRecord::release(record);
}

void MultiTransport::pushCompletion(CompletionRecord* node) {
    node->next.store(nullptr, std::memory_order_relaxed);
    CompletionRecord* prev =
        completion_head_.exchange(node, std::memory_order_acq_rel);
    prev->next.store(node, std::memory_order_release);
}

bool MultiTransport::popCompletion(BatchCompletion& out) {
    CompletionRecord* next =
        completion_tail_->next.load(std::memory_order_acquire);
    if (next == nullptr) return false;
    uint32_t claim = next->claim.load(std::memory_order_acquire);
    if (claim == CompletionRecord::kOpen) {
        uint32_t expected = CompletionRecord::kOpen;
        if (next->claim.compare_exchange_strong(
                expected, CompletionRecord::kDelivered,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            out.batch_id = next->batch_id;
            out.status = next->status;
        } else {
            out.batch_id = 0;
        }
    } else {
        out.batch_id = 0;
    }
    CompletionRecord* old = completion_tail_;
    completion_tail_ = next;
    if (old != completion_stub_) CompletionRecord::release(old);
    return true;
}

Status MultiTransport::enableBatchCompletionNotification(BatchID batch_id) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    if (completion_fd_ < 0) {
        return Status::CompletionNotificationUnsupported(
            "completion eventfd is not available");
    }
    if (globalConfig().slice_timeout > 0) {
        return Status::CompletionNotificationUnsupported(
            "completion notification requires slice_timeout disabled; "
            "timeouts are enforced only by foreground status polling");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (!batch_desc.task_list.empty()) {
        return Status::InvalidArgument(
            "enableBatchCompletionNotification must be called before "
            "submitTransfer");
    }
    batch_desc.event_enabled = true;
    // Installed once. CQ threads read the pointer without a lock.
    // freeBatchID and drain race on completion_queue_state instead.
    batch_desc.terminal_notify = &MultiTransport::onTerminal;
    batch_desc.terminal_notify_ctx = this;
    return Status::OK();
}

void MultiTransport::onTerminal(void* ctx, BatchID batch_id,
                                TransferStatus status) {
    static_cast<MultiTransport*>(ctx)->enqueueTerminal(batch_id, status);
}

void MultiTransport::enqueueTerminal(BatchID batch_id, TransferStatus status) {
    auto& batch = Transport::toBatchDesc(batch_id);
    auto* record = new CompletionRecord;
    record->batch_id = batch_id;
    record->status = status;
    // freeBatchID may already have suppressed this batch while the transfer
    // was still in flight. A lost CAS means the id must not be queued.
    uint32_t expected = BatchDesc::kCompletionIdle;
    if (!batch.completion_queue_state.compare_exchange_strong(
            expected, BatchDesc::kCompletionQueued, std::memory_order_release,
            std::memory_order_acquire)) {
        delete record;
        return;
    }
    batch.completion_record.store(record, std::memory_order_release);
    pushCompletion(record);
    // Local completion only. Peer notify stays on getBatchTransferStatus;
    // do not sendNotify from the CQ / completion path (RFC #5164).
    // One write when the queued count leaves zero. Later records stay in
    // the list until drainCompletions, which already holds the wake.
    if (completion_queued_.fetch_add(1, std::memory_order_acq_rel) != 0) {
        return;
    }
#ifdef __linux__
    if (completion_fd_ < 0) return;
    const uint64_t one = 1;
    // Wake only. EAGAIN or a short write leaves the id on the queue.
    // Do not retry here: this runs on the completion path.
    const ssize_t n = ::write(completion_fd_, &one, sizeof(one));
    (void)n;
#endif
}

Status MultiTransport::drainCompletions(std::vector<BatchCompletion>& out) {
    out.clear();
    if (completion_fd_ < 0) {
        return Status::CompletionNotificationUnsupported(
            "completion eventfd is not available");
    }
#ifdef __linux__
    uint64_t value = 0;
    const ssize_t n = ::read(completion_fd_, &value, sizeof(value));
    if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
        // The queue is still the record. Surface the ids, then the error
        // is visible on the next wait because the counter was not cleared.
        PLOG(WARNING) << "completion eventfd read failed";
    }
#endif
    for (;;) {
        const uint64_t queued =
            completion_queued_.exchange(0, std::memory_order_acq_rel);
        if (queued == 0) break;
        for (uint64_t i = 0; i < queued; ++i) {
            BatchCompletion item;
            while (!popCompletion(item)) {
                // The producer has bumped the count after linking the node.
                // A lost race with the release store is retried.
            }
            // batch_id 0 is a record freeBatchID asked drain to drop.
            // The BatchDesc is not consulted; free may already have deleted it.
            if (item.batch_id != 0) out.push_back(item);
        }
    }
    return Status::OK();
}

void MultiTransport::deferredCleanupLoop() {
    constexpr auto kCleanupInterval = std::chrono::milliseconds(100);
    std::unique_lock<std::mutex> lock(deferred_cleanup_mutex_);
    while (true) {
        if (deferred_cleanup_batches_.empty()) {
            if (stop_deferred_cleanup_) {
                return;
            }
            deferred_cleanup_cv_.wait(lock, [this] {
                return stop_deferred_cleanup_ ||
                       !deferred_cleanup_batches_.empty();
            });
            continue;
        }

        for (auto it = deferred_cleanup_batches_.begin();
             it != deferred_cleanup_batches_.end();) {
            Status status = tryFreeBatchID(it->first, it->second);
            if (status.ok()) {
                it = deferred_cleanup_batches_.erase(it);
            } else if (!status.IsBatchBusy()) {
                // A permanent error (e.g. a stale task reference) will never
                // resolve on retry; drop the entry instead of polling forever.
                LOG(ERROR) << "Dropping deferred cleanup for batch "
                           << it->first << ": " << status.ToString();
                it = deferred_cleanup_batches_.erase(it);
            } else {
                ++it;
            }
        }

        if (stop_deferred_cleanup_) {
            if (!deferred_cleanup_batches_.empty()) {
                LOG(WARNING)
                    << "Deferred cleanup stopped with "
                    << deferred_cleanup_batches_.size()
                    << " busy batch(es); leaving them allocated to avoid "
                       "blocking shutdown while transport callbacks are "
                       "still pending";
            }
            return;
        }
        deferred_cleanup_cv_.wait_for(lock, kCleanupInterval);
    }
}

#ifdef WITH_METRICS

void MultiTransport::recordTaskStart(Transport::TransferTask& task,
                                     const TransferRequest& request) {
    if (!TransferEngineMetrics::isEnabled()) return;
    if (task.start_time.time_since_epoch().count() != 0) return;
    // Scatter grouping keeps every request in a task on the same opcode.
    task.metrics_opcode = request.opcode;
    task.start_time = std::chrono::steady_clock::now();
}

void MultiTransport::recordTaskEnd(Transport::TransferTask& task,
                                   const TransferStatus& status) {
    const auto start = task.start_time;
    if (start.time_since_epoch().count() == 0) return;

    // Record the first terminal status once; completion after TIMEOUT
    // does not change the metrics outcome.
    if (status.s != Transport::TransferStatusEnum::COMPLETED &&
        status.s != Transport::TransferStatusEnum::FAILED &&
        status.s != Transport::TransferStatusEnum::CANCELED &&
        status.s != Transport::TransferStatusEnum::TIMEOUT) {
        return;
    }
    // A task refused before any slice was created reads as COMPLETED with 0
    // bytes but no transfer happened.
    if (__atomic_load_n(&task.slice_count, __ATOMIC_ACQUIRE) == 0) return;
    if (__atomic_exchange_n(&task.export_metrics_recorded, true,
                            __ATOMIC_ACQ_REL)) {
        return;
    }

    auto& metrics = TransferEngineMetrics::instance();
    auto direction = task.metrics_opcode == Transport::TransferRequest::READ
                         ? TransferEngineMetrics::Direction::Read
                         : TransferEngineMetrics::Direction::Write;
    if (status.s == Transport::TransferStatusEnum::COMPLETED) {
        // Prefer the completion callback's stamp over this observation time.
        using Clock = std::chrono::steady_clock;
        const int64_t end_ticks =
            __atomic_load_n(&task.end_ticks, __ATOMIC_RELAXED);
        const auto end = end_ticks != 0
                             ? Clock::time_point(Clock::duration(end_ticks))
                             : Clock::now();
        auto latency =
            std::chrono::duration_cast<std::chrono::microseconds>(end - start);
        metrics.recordCompleted(direction, status.transferred_bytes,
                                static_cast<uint64_t>(latency.count()));
    } else if (status.s == Transport::TransferStatusEnum::TIMEOUT) {
        metrics.recordTimeout(direction);
    } else {
        metrics.recordFailed(direction);
    }
}

void MultiTransport::recordFinishedTask(Transport::TransferTask& task) {
    // Usually a poll already recorded this task.
    if (__atomic_load_n(&task.export_metrics_recorded, __ATOMIC_ACQUIRE))
        return;
    TransferStatus status;
    status.s = static_cast<Transport::TransferStatusEnum>(
        __atomic_load_n(&task.end_status, __ATOMIC_RELAXED));
    if (status.s == Transport::TransferStatusEnum::WAITING) {
        // No completion callback saved the outcome; the slice counters hold
        // it once they are complete.
        const uint64_t failed =
            __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
        const uint64_t succeeded =
            __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
        if (succeeded + failed !=
            __atomic_load_n(&task.slice_count, __ATOMIC_ACQUIRE))
            return;
        status.s = failed ? Transport::TransferStatusEnum::FAILED
                          : Transport::TransferStatusEnum::COMPLETED;
    }
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    recordTaskEnd(task, status);
}

bool MultiTransport::metricsEnabled() {
    return TransferEngineMetrics::isEnabled();
}

void MultiTransport::recordBatchFreeGraceRecovered() {
    if (!metricsEnabled()) return;
    TransferEngineMetrics::instance().recordBatchFreeGraceRecovered();
}

void MultiTransport::recordBatchFreeDeferred(bool pin_pending) {
    if (!metricsEnabled()) return;
    TransferEngineMetrics::instance().recordBatchFreeDeferred(pin_pending);
}

#else

void MultiTransport::recordTaskStart(Transport::TransferTask&,
                                     const TransferRequest&) {}

void MultiTransport::recordTaskEnd(Transport::TransferTask&,
                                   const TransferStatus&) {}

void MultiTransport::recordFinishedTask(Transport::TransferTask&) {}

bool MultiTransport::metricsEnabled() { return false; }

void MultiTransport::recordBatchFreeGraceRecovered() {}

void MultiTransport::recordBatchFreeDeferred(bool) {}

#endif  // WITH_METRICS

bool MultiTransport::supportsParallelBatchSubmit(Transport::SegmentID peer) {
    auto segment = metadata_->getSegmentDescByID(peer);
    if (!segment) return false;
#ifdef ENABLE_MULTI_PROTOCOL
    if (segment->protocol.find(',') != std::string::npos) {
        // Addresses can choose different protocols. Cover this peer's whole
        // advertised set, not unrelated installed transports or only address 0.
        std::istringstream protocols(segment->protocol);
        std::string protocol;
        bool found = false;
        while (std::getline(protocols, protocol, ',')) {
            auto it = transport_map_.find(protocol);
            if (it == transport_map_.end() || !it->second ||
                !it->second->supportsParallelBatchSubmit())
                return false;
            found = true;
        }
        return found;
    }
#endif
    // Homogeneous routing is address independent. Reuse the native resolver,
    // including its aliases and platform mappings, for this single peer.
    TransferRequest route{};
    route.target_id = peer;
    Transport* transport = nullptr;
    return selectTransport(route, transport).ok() && transport &&
           transport->supportsParallelBatchSubmit();
}

Status MultiTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    return submitTransfer(batch_id, entries, nullptr);
}

Status MultiTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries,
    std::vector<size_t>* task_sizes) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (batch_desc.cancelled.load(std::memory_order_acquire)) {
        return Status::InvalidArgument("Cannot submit to a cancelled batch");
    }
    if (!task_sizes &&
        batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        return Status::TooManyRequests(
            "Exceed the limitation of batch capacity");
    }

    // RFC #5164: an event-enabled batch is one submit and at most one
    // completion record. An empty submit is not that submission, so a later
    // real submit is still allowed. Legacy empty submit stays OK.
    if (batch_desc.event_enabled && !batch_desc.task_list.empty()) {
        return Status::InvalidArgument(
            "event-enabled batch allows only one submitTransfer; "
            "freeBatchID and allocateBatchID again");
    }
    if (batch_desc.event_enabled && entries.empty()) {
        return Status::InvalidArgument(
            "event-enabled batch rejects an empty submit");
    }

    std::vector<Transport*> transports;
    auto select_status = selectTransports(entries, transports);
    if (!select_status.ok()) return select_status;

    if (entries.empty()) return Status::OK();
    auto& task_list = batch_desc.task_list;
    const bool all_counter = std::all_of(
        transports.begin(), transports.end(),
        [](Transport* t) { return t->supportsBatchCompletionCounter(); });
    if (batch_desc.event_enabled && !all_counter) {
        return Status::CompletionNotificationUnsupported(
            "event-enabled batch requires a transport that publishes "
            "completion without foreground polling");
    }
    batch_desc.counter_eligible =
        (task_list.empty() || batch_desc.counter_eligible) && all_counter;
    batch_desc.status_cached.store(false, std::memory_order_relaxed);
    batch_desc.is_finished.store(false, std::memory_order_relaxed);
    batch_desc.finished_transfer_bytes.store(0, std::memory_order_relaxed);

    task_list.reserve(task_list.size() + entries.size());
    std::unordered_map<Transport*, std::vector<Transport::TransferTask*> >
        submit_tasks;
    Transport* last_transport = nullptr;
    std::vector<Transport::TransferTask*>* last_transport_tasks = nullptr;
    bool last_needs_unseal = false;
    bool last_seals_during_submit = false;
    if (task_sizes) task_sizes->reserve(entries.size());
    for (size_t i = 0; i < entries.size();) {
        Transport* transport = transports[i];
        if (transport != last_transport) {
            last_transport = transport;
            last_seals_during_submit = isClassicRdma(transport);
            last_needs_unseal = transport->supportsBatchCompletionCounter() &&
                                !last_seals_during_submit;
            auto& vec = submit_tasks[transport];
            if (vec.empty()) vec.reserve(entries.size() - i);
            last_transport_tasks = &vec;
        }
        size_t count = 1;
        const auto group_id = entries[i].task_group_id;
        if (task_sizes && group_id != TransferRequest::kNoTaskGroup &&
            transport->supportsGroupedScatter()) {
            while (i + count < entries.size() &&
                   entries[i + count].task_group_id == group_id &&
                   entries[i + count].opcode == entries[i].opcode &&
                   transports[i + count] == transport)
                ++count;
        }
        auto& task = task_list.emplace_back();
        task.batch_id = batch_id;
        task.transport_ = transport;
#ifdef USE_ASCEND_HETEROGENEOUS
        task.request = const_cast<Transport::TransferRequest*>(&entries[i]);
#else
        task.request = &entries[i];
#endif
        task.request_count = count;
        if (last_needs_unseal) Transport::Slice::unsealTaskSubmission(&task);
#ifdef USE_EVENT_DRIVEN_COMPLETION
        if (count > 1 && !last_seals_during_submit)
            Transport::Slice::unsealTaskSubmission(&task);
#endif
        recordTaskStart(task, entries[i]);
        last_transport_tasks->push_back(&task);
        if (task_sizes) task_sizes->push_back(count);
        i += count;
    }
    if (task_sizes) batch_desc.batch_size = task_list.size();
    // Arm the completion latch before any submitTransferTask. A seal that
    // finishes inside submit can release tokens early; the extra +1 keeps
    // publication with this call's success/failure.
    if (batch_desc.event_enabled) {
        batch_desc.pending.store(task_list.size() + 1,
                                 std::memory_order_release);
    }
    Status overall_status = Status::OK();
    for (auto& entry : submit_tasks) {
        auto status = entry.first->submitTransferTask(entry.second);
        if (!isClassicRdma(entry.first) || !status.ok()) {
            for (auto* task : entry.second) {
                if ((__atomic_load_n(&task->completion_state,
                                     __ATOMIC_RELAXED) &
                     Transport::Slice::kCompletionSealBit) == 0)
                    Transport::Slice::sealTaskSubmission(task);
            }
        }
        if (!status.ok()) {
            batch_desc.counter_eligible = false;
            // LOG(ERROR) << "Failed to submit transfer task to "
            //            << entry.first->getName();
            overall_status = status;
        }
    }
    // Non-event batches stop here. They never touch the latch.
    if (!batch_desc.event_enabled) return overall_status;
    // A failed submit leaves the extra token held so the latch never
    // reaches 0 and no ready_ row is published for an id the caller
    // never received.
    if (!overall_status.ok()) return overall_status;
    // Pin across the tail release: a dispatcher can drain and free as
    // soon as the record is queued, while this tail still reads the batch.
    batch_desc.active_completion_callbacks.fetch_add(1,
                                                     std::memory_order_acq_rel);
    batch_desc.releaseCompletionLatchToken();
    batch_desc.active_completion_callbacks.fetch_sub(1,
                                                     std::memory_order_acq_rel);
    return overall_status;
}

void MultiTransport::closePreparedSegment(Transport::SegmentID id) {
    std::lock_guard lock(prepared_peers_mutex_);
    auto it = prepared_peers_.find(id);
    if (it == prepared_peers_.end()) return;
    if (auto flag = it->second.lock())
        flag->store(true, std::memory_order_release);
    prepared_peers_.erase(it);
}

Status MultiTransport::prepareBatch(BatchID id, PreparedTransfer& plan) {
    std::vector<Transport*> routes;
    for (const auto& request : plan.requests) {
        auto& peer = plan.peers[request.target_id];
        if (peer.desc) continue;
        {
            std::lock_guard lock(prepared_peers_mutex_);
            auto& slot = prepared_peers_[request.target_id];
            peer.closed = slot.lock();
            if (!peer.closed) {
                peer.closed = std::make_shared<std::atomic<bool>>(false);
                slot = peer.closed;
            }
        }
        peer.desc = metadata_->getSegmentDescByID(request.target_id);
        if (!peer.desc) return Status::InvalidArgument("Invalid prepared peer");
    }
    auto status = selectTransports(plan.requests, routes);
    if (!status.ok()) return status;

    auto& batch = Transport::toBatchDesc(id);
    batch.prepared = true;
    batch.counter_eligible = std::all_of(
        routes.begin(), routes.end(),
        [](Transport* t) { return t->supportsBatchCompletionCounter(); });
    auto& tasks = batch.task_list;
    tasks.resize(routes.size());
    plan.drained.resize(tasks.size());
#ifdef USE_ASCEND_HETEROGENEOUS
    plan.working_requests = plan.requests;
    auto& requests = plan.working_requests;
#else
    auto& requests = plan.requests;
#endif
    for (size_t i = 0; i < tasks.size(); ++i) {
        tasks[i].batch_id = id;
        tasks[i].request = &requests[i];
        tasks[i].transport_ = routes[i];
        // No work has been posted, including on a partial preparation error.
        tasks[i].is_finished = true;
        plan.groups[routes[i]].tasks.push_back(&tasks[i]);
    }
    for (auto& [transport, group] : plan.groups) {
        auto prepared =
            transport->prepareTransferTasks(group.tasks, group.post);
        if (!prepared.ok()) return prepared;
    }
    return Status::OK();
}

Status MultiTransport::submitPreparedBatch(BatchID id, PreparedTransfer& plan) {
    auto& batch = Transport::toBatchDesc(id);
    // Validate each distinct endpoint before posting any group. A refresh
    // may have replaced its descriptor since the plan was built.
    for (const auto& [target, peer] : plan.peers) {
        const auto current = metadata_->getSegmentDescByID(target);
        if (peer.closed->load(std::memory_order_acquire) || !current ||
            (current != peer.desc &&
             (current->metadata_version != peer.desc->metadata_version ||
              *current != *peer.desc))) {
            plan.replayable = false;
            return Status::InvalidArgument(
                "Prepared peer changed; prepare a new batch");
        }
    }
    batch.finished_task_count.store(0, std::memory_order_relaxed);
    batch.finished_transfer_bytes.store(0, std::memory_order_relaxed);
    batch.status_cached.store(false, std::memory_order_relaxed);
    batch.has_failure.store(false, std::memory_order_relaxed);
    batch.is_finished.store(false, std::memory_order_relaxed);
    std::fill(plan.drained.begin(), plan.drained.end(), false);
#ifdef USE_ASCEND_HETEROGENEOUS
    std::copy(plan.requests.begin(), plan.requests.end(),
              plan.working_requests.begin());
#endif
    Status result = Status::OK();
    for (auto& [transport, group] : plan.groups) {
        const bool counter = transport->supportsBatchCompletionCounter();
        for (auto* task : group.tasks) {
            const size_t index = task - batch.task_list.data();
#ifdef USE_ASCEND_HETEROGENEOUS
            auto* request = &plan.working_requests[index];
#else
            auto* request = &plan.requests[index];
#endif
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            const auto rdma_mode = task->rdma_congestion_control_mode;
#endif
            auto slices = group.post ? std::move(task->slice_list)
                                     : std::vector<Transport::Slice*>{};
            // Reinitialize all per-submission state, including metrics. Task
            // addresses are stable for the transport plan and its CQ callbacks.
            std::destroy_at(task);
            std::construct_at(task);
            task->request = request;
            task->transport_ = transport;
            task->batch_id = id;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            task->rdma_congestion_control_mode = rdma_mode;
#endif
            if (group.post) {
                task->slice_list = std::move(slices);
                task->slice_count = task->slice_list.size();
                task->total_bytes = request->length;
            }
            if (counter) Transport::Slice::unsealTaskSubmission(task);
            recordTaskStart(*task, *request);
        }
        auto status = group.post ? group.post()
                                 : transport->submitTransferTask(group.tasks);
        if (counter) {
            for (auto* task : group.tasks)
                Transport::Slice::sealTaskSubmission(task);
        }
        if (!status.ok()) {
            result = status;
            // A transport may already have published a prefix of the tasks.
            for (auto* task : group.tasks) {
                if (task->slice_count == 0) {
                    plan.drained[task - batch.task_list.data()] = true;
                    task->is_finished = true;
                }
            }
        }
    }
    return result;
}

int MultiTransport::pollPreparedBatch(BatchID id, PreparedTransfer& plan,
                                      bool failed) {
    auto& batch = Transport::toBatchDesc(id);
    if (!plan.replayable) return -1;  // rejected before publication
    if (batch.counter_eligible && !failed &&
        globalConfig().slice_timeout <= 0 &&
        !batch.has_failure.load(std::memory_order_acquire) &&
        batch.finished_task_count.load(std::memory_order_acquire) <
            batch.task_list.size())
        return 0;
    bool pending = false;
    for (size_t i = 0; i < batch.task_list.size(); ++i) {
        if (plan.drained[i]) continue;
        TransferStatus status{};
        auto rc = getTransferStatus(id, i, status);
        if (rc.ok() && (status.s == Transport::COMPLETED ||
                        status.s == Transport::FAILED)) {
            plan.drained[i] = true;
            __atomic_store_n(&batch.task_list[i].is_finished, true,
                             __ATOMIC_RELEASE);
            failed |= status.s == Transport::FAILED;
        } else {
            pending = true;
            failed |= !rc.ok() || (status.s != Transport::WAITING &&
                                   status.s != Transport::PENDING);
        }
    }
    // Slice counters become terminal before the final callback drops its pin.
    // A subsequent post must not reset state still used by that callback.
    if (pending ||
        batch.active_completion_callbacks.load(std::memory_order_acquire) != 0)
        return failed ? -2 : 0;
    if (batch.write_outcome_unknown.load(std::memory_order_acquire)) {
        plan.replayable = false;
        return -1;
    }
    return failed ? -1 : 1;
}

Status MultiTransport::submitScatter(
    const std::vector<TransferRequest>& entries,
    ScatterSubmission& submission) {
    submission = {};
    if (entries.empty())
        return Status::InvalidArgument("scatter transfer is empty");
    submission.batch_id = allocateBatchID(0);
    if (!Transport::isValidBatchID(submission.batch_id))
        return Status::InvalidArgument(
            "failed to allocate scatter transfer batch");
    return submitTransfer(submission.batch_id, entries, &submission.task_sizes);
}

#ifdef ENABLE_MULTI_PROTOCOL
Status MultiTransport::mp_submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries,
    std::string& proto) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (batch_desc.cancelled.load(std::memory_order_acquire)) {
        return Status::InvalidArgument("Cannot submit to a cancelled batch");
    }
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        return Status::TooManyRequests(
            "Exceed the limitation of batch capacity");
    }

    if (entries.empty()) return Status::OK();

    // Explicit-protocol dispatch retains transport-specific polling and is
    // not a polling-free eventfd path.
    if (batch_desc.event_enabled) {
        return Status::CompletionNotificationUnsupported(
            "event-enabled batch does not support mp_submitTransfer");
    }

    // Resolve every route before adding tasks so a rejected request leaves the
    // batch available for a corrected submission.
    std::vector<Transport*> transports;
    transports.reserve(entries.size());
    for (const auto& request : entries) {
        Transport* transport = nullptr;
        auto status = mp_selectTransport(request, transport, proto);
        if (!status.ok()) return status;
        assert(transport);
        transports.push_back(transport);
    }

    batch_desc.counter_eligible = false;
    batch_desc.status_cached.store(false, std::memory_order_relaxed);
    batch_desc.is_finished.store(false, std::memory_order_relaxed);
    batch_desc.finished_transfer_bytes.store(0, std::memory_order_relaxed);
    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());

    std::unordered_map<Transport*, std::vector<Transport::TransferTask*> >
        submit_tasks;
    for (size_t i = 0; i < entries.size(); ++i) {
        auto& request = entries[i];
        auto* transport = transports[i];
        auto& task = batch_desc.task_list[task_id + i];
        task.batch_id = batch_id;
        task.transport_ = transport;
#ifdef USE_ASCEND_HETEROGENEOUS
        task.request = const_cast<Transport::TransferRequest*>(&request);
#else
        task.request = &request;
#endif
        if (transport->supportsBatchCompletionCounter() &&
            !isClassicRdma(transport))
            Transport::Slice::unsealTaskSubmission(&task);
        recordTaskStart(task, request);
        submit_tasks[transport].push_back(&task);
    }
    Status overall_status = Status::OK();
    for (auto& entry : submit_tasks) {
        auto status = entry.first->submitTransferTask(entry.second);
        if (!isClassicRdma(entry.first) || !status.ok()) {
            for (auto* task : entry.second) {
                if ((__atomic_load_n(&task->completion_state,
                                     __ATOMIC_RELAXED) &
                     Transport::Slice::kCompletionSealBit) == 0)
                    Transport::Slice::sealTaskSubmission(task);
            }
        }
        if (!status.ok()) {
            // LOG(ERROR) << "Failed to submit transfer task to "
            //            << entry.first->getName();
            overall_status = status;
        }
    }
    return overall_status;
}
#endif

Status MultiTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                         TransferStatus& status) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument("Task ID out of range");
    }
    auto& task = batch_desc.task_list[task_id];

    // Helper: check if any slice has exceeded the configured timeout.
    // Returns true if a timeout was detected (and logs it).
    auto checkSliceTimeout = [&](const Transport::TransferTask& t) -> bool {
        if (globalConfig().slice_timeout <= 0) return false;
        auto current_ts = getCurrentTimeInNano();
        const int64_t kPacketDeliveryTimeout =
            globalConfig().slice_timeout * 1000000000;
        for (auto& slice : t.slice_list) {
            auto ts = slice->ts;
            if (ts > 0 && current_ts > ts &&
                current_ts - ts > kPacketDeliveryTimeout) {
                LOG(INFO) << "Slice timeout detected";
                return true;
            }
        }
        return false;
    };

    // If the task has an associated transport, delegate to its
    // getTransferStatus() to trigger transport-specific completion
    // polling. For example, the NVLink async transport polls CUDA
    // streams via cudaStreamQuery() here; without this call the
    // slice statuses (and therefore success/failed_slice_count)
    // would never be updated.
    if (task.transport_) {
        auto ret =
            task.transport_->getTransferStatus(batch_id, task_id, status);
        if (!ret.ok()) return ret;

        // Apply timeout check on top of the transport result.
        if (status.s == Transport::TransferStatusEnum::WAITING &&
            checkSliceTimeout(task)) {
            status.s = Transport::TransferStatusEnum::TIMEOUT;
        }
        recordTaskEnd(task, status);
        return Status::OK();
    }

    // Fallback for tasks without a transport pointer (legacy path)
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Completion counters publish the byte updates made by
    // Slice::markSuccess().
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    assert(task.slice_count);
    if (success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count) {
            status.s = Transport::TransferStatusEnum::FAILED;
        } else {
            status.s = Transport::TransferStatusEnum::COMPLETED;
        }
        __atomic_store_n(&task.is_finished, true, __ATOMIC_RELAXED);
    } else {
        if (checkSliceTimeout(task)) {
            status.s = Transport::TransferStatusEnum::TIMEOUT;
        } else {
            status.s = Transport::TransferStatusEnum::WAITING;
        }
    }
    recordTaskEnd(task, status);
    return Status::OK();
}

static Status lookupTask(BatchID batch_id, size_t task_id,
                         const Transport::TransferTask*& task) {
    if (!Transport::isValidBatchID(batch_id))
        return Status::InvalidArgument("Invalid batch ID");
    const auto& batch_desc = Transport::toBatchDesc(batch_id);
    if (task_id >= batch_desc.task_list.size())
        return Status::InvalidArgument("Task ID out of range");
    task = &batch_desc.task_list[task_id];
    return Status::OK();
}

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
static TaskCongestionState stateWithTaskFailure(
    const Transport::TransferTask& task, TaskCongestionState state) {
    return state == TaskCongestionState::kNormal &&
                   __atomic_load_n(&task.failed_slice_count,
                                   __ATOMIC_ACQUIRE) != 0
               ? TaskCongestionState::kUnknown
               : state;
}
#endif

Status MultiTransport::getTaskCongestionState(
    BatchID batch_id, size_t task_id, TaskCongestionState& state) const {
    const Transport::TransferTask* task_ptr;
    auto status = lookupTask(batch_id, task_id, task_ptr);
    if (!status.ok()) return status;
    state = TaskCongestionState::kUnknown;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    const auto& task = *task_ptr;
    auto observation = std::atomic_load_explicit(&task.congestion_observation,
                                                 std::memory_order_acquire);
    if (observation) {
        state = stateWithTaskFailure(task, observation->state());
    } else if (task.rdma_congestion_control_mode.observed &&
               task.rdma_congestion_control_mode.value !=
                   TaskCongestionControllerMode::kOff &&
               __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE) ==
                   0) {
        state = TaskCongestionState::kNormal;
    }
#endif
    return Status::OK();
}

Status MultiTransport::getTaskCongestionDetail(
    BatchID batch_id, size_t task_id, TaskCongestionDetail& detail) const {
    const Transport::TransferTask* task_ptr;
    auto status = lookupTask(batch_id, task_id, task_ptr);
    if (!status.ok()) return status;
    const auto& task = *task_ptr;
    detail = TaskCongestionDetail{};
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    auto observation = std::atomic_load_explicit(&task.congestion_observation,
                                                 std::memory_order_acquire);
    if (observation) {
        detail = observation->detail();
        detail.state = stateWithTaskFailure(task, detail.state);
    } else if (task.rdma_congestion_control_mode.observed) {
        detail.attempt_kind = TaskCongestionAttemptKind::kRdma;
        detail.controller_mode = task.rdma_congestion_control_mode;
        if (__atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE) == 0)
            detail.state = task.rdma_congestion_control_mode.value ==
                                   TaskCongestionControllerMode::kOff
                               ? TaskCongestionState::kUnknown
                               : TaskCongestionState::kNormal;
    } else if (task.transport_) {
        detail.attempt_kind = TaskCongestionAttemptKind::kOther;
    }
#else
    if (task.transport_)
        detail.attempt_kind = TaskCongestionAttemptKind::kOther;
#endif
    return Status::OK();
}

Status MultiTransport::getScatterRequestStatuses(
    BatchID batch_id, size_t task_id,
    std::vector<TransferStatusEnum>& request_statuses) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (task_id >= batch_desc.task_list.size())
        return Status::InvalidArgument("Task ID out of range");

    const auto& task = batch_desc.task_list[task_id];
    if (!task.request || task.request_count == 0)
        return Status::InvalidArgument("Invalid grouped scatter task");
    const auto success_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    const auto failed_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    if (success_count + failed_count != task.slice_count)
        return Status::InvalidArgument("Grouped scatter task is not complete");

    request_statuses.assign(task.request_count, TransferStatusEnum::COMPLETED);
    size_t slice_index = 0;
    for (size_t i = 0; i < task.request_count; ++i) {
        size_t remaining = task.request[i].length;
        while (remaining != 0 && slice_index < task.slice_list.size()) {
            const auto* slice = task.slice_list[slice_index++];
            if (slice->length > remaining)
                return Status::InvalidArgument(
                    "Invalid grouped scatter slice layout");
            remaining -= slice->length;
            if (slice->status != Transport::Slice::SUCCESS)
                request_statuses[i] = TransferStatusEnum::FAILED;
        }
        if (remaining != 0) request_statuses[i] = TransferStatusEnum::FAILED;
    }
    if (slice_index != task.slice_list.size())
        return Status::InvalidArgument("Invalid grouped scatter slice layout");
    return Status::OK();
}

Status MultiTransport::getBatchTransferStatus(BatchID batch_id,
                                              TransferStatus& status,
                                              bool walk_tasks) {
    if (!Transport::isValidBatchID(batch_id)) {
        return Status::InvalidArgument("Invalid batch ID");
    }
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    status.transferred_bytes = 0;

    if (batch_desc.status_cached.load(std::memory_order_acquire) ||
        task_count == 0) {
        status.s = Transport::TransferStatusEnum::COMPLETED;
        status.transferred_bytes =
            batch_desc.finished_transfer_bytes.load(std::memory_order_relaxed);
        return Status::OK();
    }

    // Capability, not a nonzero counter, determines whether polling can be
    // skipped. Mixed/legacy transports may need polling to make progress.
    // Timeout and failure inspection still use the per-task path.
    const uint64_t finished =
        batch_desc.finished_task_count.load(std::memory_order_acquire);
    if (!walk_tasks && batch_desc.counter_eligible &&
        globalConfig().slice_timeout <= 0 &&
        !batch_desc.has_failure.load(std::memory_order_acquire) &&
        finished < task_count) {
        // Skip the per-task walk. transferred_bytes stays 0 (a valid lower
        // bound) until COMPLETED, when the walk below fills the real total.
        status.s = Transport::TransferStatusEnum::WAITING;
        return Status::OK();
    }
    // On completion, walk once to aggregate bytes and let getTransferStatus
    // set is_finished. The WAITING fast path does not write is_finished.

    size_t success_count = 0;
    bool any_failed = false;
    for (size_t task_id = 0; task_id < task_count; task_id++) {
        // Once a failure is seen, the walk continues only to record metrics
        // for tasks that finished later. Tasks already recorded have nothing
        // left to report, so skip the transport query for them.
#ifdef WITH_METRICS
        if (any_failed &&
            __atomic_load_n(
                &batch_desc.task_list[task_id].export_metrics_recorded,
                __ATOMIC_ACQUIRE))
            continue;
#endif
        TransferStatus task_status;
        auto ret = getTransferStatus(batch_id, task_id, task_status);

        if (!ret.ok()) {
            status.s = Transport::TransferStatusEnum::FAILED;
            return Status::OK();
        }

        if (task_status.s == Transport::TransferStatusEnum::COMPLETED) {
            status.transferred_bytes += task_status.transferred_bytes;
            success_count++;
        } else if (task_status.s == Transport::TransferStatusEnum::FAILED ||
                   task_status.s == Transport::TransferStatusEnum::TIMEOUT) {
            any_failed = true;
            // With metrics, keep going so every finished task is recorded.
            if (!metricsEnabled()) break;
        }
    }
    if (any_failed) {
        status.s = Transport::TransferStatusEnum::FAILED;
        // Opt-in batches share the fd byte rule once every task has settled.
        // Legacy transports such as NVMeoF report bytes only from
        // getTransferStatus, so their walk sum stays as it is.
        if (batch_desc.event_enabled &&
            batch_desc.finished_task_count.load(std::memory_order_acquire) >=
                task_count) {
            status.transferred_bytes = batch_desc.settledTransferredBytes();
        }
        return Status::OK();
    }

    status.s = (success_count == task_count)
                   ? Transport::TransferStatusEnum::COMPLETED
                   : Transport::TransferStatusEnum::WAITING;
    if (status.s == Transport::TransferStatusEnum::COMPLETED) {
        batch_desc.finished_transfer_bytes.store(status.transferred_bytes,
                                                 std::memory_order_relaxed);
        batch_desc.status_cached.store(true, std::memory_order_release);
        batch_desc.is_finished.store(true, std::memory_order_release);
    }
    return Status::OK();
}

Transport* MultiTransport::installTransport(const std::string& proto,
                                            std::shared_ptr<Topology> topo) {
#ifdef USE_NCCL_HOST
    if ((proto == "nccl" && !transport_map_.empty()) ||
        (proto != "nccl" && transport_map_.count("nccl") != 0)) {
        LOG(ERROR) << "NCCL host transport must be the only transport "
                      "installed in a Transfer Engine instance";
        return nullptr;
    }
#endif
    Transport* transport = nullptr;
    if (std::string(proto) == "rdma" || std::string(proto) == "rdma_twosided") {
        if ((proto == "rdma" && transport_map_.count("rdma_twosided")) ||
            (proto == "rdma_twosided" && transport_map_.count("rdma"))) {
            LOG(ERROR) << "Cannot install both rdma and rdma_twosided "
                          "transports in the same Transfer Engine instance";
            return nullptr;
        }
        if (std::string(proto) == "rdma") {
            transport = new RdmaTransport();
        } else {
            transport = new RdmaTwoSidedTransport();
        }
        static_cast<RdmaTransport*>(transport)->setNotifyEnabled(
            rdma_notify_enabled_);
    }
#ifdef USE_UB
    else if (std::string(proto) == "ub") {
        transport = new UbTransport();
    }
#endif
#ifdef USE_BAREX
    else if (std::string(proto) == "barex") {
        transport = new BarexTransport();
    }
#endif
#ifdef USE_TCP
    else if (std::string(proto) == "tcp") {
        transport = new TcpTransport();
    }
#endif
#ifdef USE_NVMEOF
    else if (std::string(proto) == "nvmeof") {
        transport = new NVMeoFTransport();
    }
#endif
#ifdef USE_NCCL_HOST
    else if (std::string(proto) == "nccl") {
        transport = new NcclHostTransport();
    }
#endif
#ifdef USE_ASCEND_DIRECT
    else if (std::string(proto) == "ascend") {
        transport = new AscendDirectTransport();
    }
#endif
#ifdef USE_ASCEND_HETEROGENEOUS
    else if (std::string(proto) == "ascend") {
        transport = new HeterogeneousRdmaTransport();
    }
#endif

#ifdef USE_INTRA_NVLINK
    else if (std::string(proto) == "nvlink_intra") {
        transport = new IntraNodeNvlinkTransport();
    }
#endif

#ifdef USE_HIP
    else if (std::string(proto) == "hip") {
        transport = new HipTransport();
    }
#endif
#ifdef USE_HYLINK
    else if (std::string(proto) == "hylink") {
        transport = new HylinkTransport();
    }
#endif
#ifdef USE_MACA
    else if (std::string(proto) == "maca") {
        transport = new MacaTransport();
    }
#endif
#ifdef USE_MUSA
    else if (std::string(proto) == "musa") {
        transport = new MusaTransport();
    }
#endif
#ifdef USE_MNNVL
    else if (std::string(proto) == "nvlink") {
        transport = new NvlinkTransport();
    }
#endif  // USE_MNNVL
#ifdef USE_CXL
    else if (std::string(proto) == "cxl") {
        transport = new CxlTransport();
    }
#endif
    else if (std::string(proto) == "shm") {
        transport = new ShmTransport();
    }
#ifdef USE_UBSHMEM
    else if (std::string(proto) == "ubshmem") {
        transport = new UBShmemTransport();
    }
#endif
#ifdef USE_FLAGCX
    else if (std::string(proto) == "flagcx") {
        transport = new FlagCxTransport();
    }
#endif
#ifdef USE_EFA
    else if (std::string(proto) == "efa") {
        transport = new EfaTransport();
    }
#endif
#ifdef USE_CXI
    else if (std::string(proto) == "cxi") {
        transport = new CxiTransport();
    }
#endif
#ifdef USE_SUNRISE
    else if (std::string(proto) == "sunrise_link") {
        transport = new SunriseLinkTransport();
    }
#endif

    if (!transport) {
        LOG(ERROR) << "Unsupported transport " << proto
                   << ", please rebuild Mooncake";
        return nullptr;
    }

#ifdef USE_BAREX
    bool use_eic = false;
    for (auto& dev : topo->getHcaList()) {
        if (dev.find("soe") != std::string::npos ||
            dev.find("solar") != std::string::npos) {
            use_eic = true;
        }
    }

    if (std::string(proto) == "barex") {
        std::string nics;
        for (auto& dev : topo->getHcaList()) {
            if (use_eic) {
                if (dev.find("soe") == std::string::npos &&
                    dev.find("solar") == std::string::npos) {
                    // ignore no eic nics
                    continue;
                }
            }
            nics += dev;
            nics += ",";
        }

        // Remove the last extra comma
        if (!nics.empty()) {
            nics.pop_back();
        }

        if (!nics.empty()) {
            LOG(INFO) << "ACCL_USE_NICS is set to " << nics;
            setenv("ACCL_USE_NICS", nics.c_str(), 1);
        }
    }
#endif
    if (transport->install(local_server_name_, metadata_, topo)) {
        delete transport;
        return nullptr;
    }

    transport_map_[proto] = std::shared_ptr<Transport>(transport);
    return transport;
}

Status MultiTransport::selectTransports(
    const std::vector<TransferRequest>& entries,
    std::vector<Transport*>& transports) {
    transports.clear();
    transports.reserve(entries.size());
    Transport* reused_transport = nullptr;
    Transport::SegmentID reused_target = 0;
    bool reuse_allowed = false;
    const bool metacache = globalConfig().metacache;
    for (const auto& request : entries) {
        Transport* transport = nullptr;
        // Reuse only address-independent routes within this submission. Mixed
        // protocol segments must still resolve each address independently, and
        // disabling the metadata cache must retain the explicit refresh
        // behavior. This restores MultiTransport routing (protocol to
        // Transport*), not RDMA's per-target SegmentDesc fetch inside
        // submitTransferTask.
        if (reuse_allowed && reused_transport && metacache &&
            request.target_id == reused_target) {
            transport = reused_transport;
        } else {
            auto status = selectTransport(request, transport, &reuse_allowed);
            if (!status.ok()) return status;
            assert(transport);
            reused_transport = transport;
            reused_target = request.target_id;
        }
        transports.push_back(transport);
    }
    return Status::OK();
}

Status MultiTransport::selectTransport(const TransferRequest& entry,
                                       Transport*& transport,
                                       bool* allows_reuse) {
    auto target_segment_desc = metadata_->getSegmentDescByID(entry.target_id);
    if (!target_segment_desc) {
        if (allows_reuse) *allows_reuse = false;
        return Status::InvalidArgument("Invalid target segment ID " +
                                       std::to_string(entry.target_id));
    }
#ifdef ENABLE_MULTI_PROTOCOL
    // Offset-based routing is only compiled for mixed-protocol segments.
    // A homogeneous batch can reuse this Transport*.
    if (allows_reuse) {
        *allows_reuse =
            target_segment_desc->protocol.find(',') == std::string::npos;
    }
#else
    if (allows_reuse) *allows_reuse = true;
#endif

    auto proto = target_segment_desc->protocol;
#ifdef ENABLE_MULTI_PROTOCOL
    // Multi-protocol segment (e.g. "rdma,hip"): a single batch may target
    // buffers owned by different transports (the device KV pool via hip, the
    // host aux/metadata buffers via rdma). Route each request to the transport
    // that owns the buffer covering the target address. When a buffer is
    // registered under more than one protocol (the device KV pool is registered
    // by both rdma and hip), pick the highest-performance transport by a fixed
    // priority instead of relying on buffer registration order.
    if (proto.find(',') != std::string::npos) {
        auto protocol_priority = [](const std::string& p) {
            // hip is intra-node GPU-IPC only. On a cross-node request a
            // hip+rdma segment must fall through to rdma; allow deployments
            // that know they need the cross-node path to de-prioritize hip.
            if (p == "hylink") return std::getenv("MC_DISABLE_HYLINK") ? 0 : 5;
            if (p == "hip") return std::getenv("MC_DISABLE_HIP") ? 0 : 4;
            if (p == "maca") return std::getenv("MC_DISABLE_MACA") ? 0 : 4;
            if (p == "musa") return std::getenv("MC_DISABLE_MUSA") ? 0 : 4;
            if (p == "shm") return 4;
            if (p == "cxl") return 3;
            if (p == "rdma") return 2;
            if (p == "tcp") return 1;
            return 0;
        };
        // hip transport uses GPU IPC, which cannot reach a GPU on another host.
        // The device KV pool is registered under both rdma and hip, so a
        // cross-host target must skip its hip buffers and fall back to rdma.
        // This makes the intra-node fast path (hip) and the cross-node path
        // (rdma) work automatically from a single multi-protocol segment,
        // without requiring the operator to set MC_DISABLE_HIP.
        const bool local_ipc_reachable = isLocalIpcReachableTarget(
            target_segment_desc->name, local_server_name_);
        std::string chosen;
        int chosen_priority = -1;
        for (const auto& buffer : target_segment_desc->buffers) {
            // CXL buffers locate via offset + cxl_base_addr; all other
            // protocols use the absolute virtual address in buffer.addr.
            uint64_t start =
                (buffer.protocol == "cxl")
                    ? buffer.offset + target_segment_desc->cxl_base_addr
                    : buffer.addr;
            if (entry.target_offset >= start &&
                entry.target_offset < start + buffer.length) {
                if ((buffer.protocol == "hip" || buffer.protocol == "musa" ||
                     buffer.protocol == "shm") &&
                    !local_ipc_reachable) {
                    continue;
                }
                int priority = protocol_priority(buffer.protocol);
                if (priority > chosen_priority) {
                    chosen = buffer.protocol;
                    chosen_priority = priority;
                }
            }
        }
        if (chosen.empty()) {
            return Status::InvalidArgument(
                "No matching buffer for target offset in multi-protocol "
                "segment " +
                std::to_string(entry.target_id));
        }
        if (!transport_map_.count(chosen) && chosen == "rdma" &&
            transport_map_.count("rdma_twosided")) {
            chosen = "rdma_twosided";
        }
        if (!transport_map_.count(chosen)) {
            return Status::NotSupportedTransport("Transport " + chosen +
                                                 " not installed");
        }
        if (globalConfig().trace) {
            LOG(INFO) << "MultiTransport::selectTransport route: target_id="
                      << entry.target_id << " segment_protocol=\"" << proto
                      << "\" local_ipc_reachable=" << local_ipc_reachable
                      << " chosen=" << chosen;
        }
        transport = transport_map_[chosen].get();
        return Status::OK();
    }
#endif
#ifdef USE_ASCEND_HETEROGENEOUS
    // When USE_ASCEND_HETEROGENEOUS is enabled:
    // - Target side directly reuses RDMA Transport
    // - Initiator side uses heterogeneous_rdma_transport
    if (target_segment_desc->protocol == "rdma") {
        proto = "ascend";
    }
#endif
    // RdmaTwoSidedTransport still publishes segment protocol "rdma" (one-sided
    // memory path). Route those segments to the installed twosided transport.
    if (!transport_map_.count(proto) && proto == "rdma" &&
        transport_map_.count("rdma_twosided")) {
        transport = transport_map_["rdma_twosided"].get();
        return Status::OK();
    }
    if (!transport_map_.count(proto)) {
        return Status::NotSupportedTransport("Transport " + proto +
                                             " not installed");
    }
    transport = transport_map_[proto].get();
    return Status::OK();
}

#ifdef ENABLE_MULTI_PROTOCOL
Status MultiTransport::mp_selectTransport(const TransferRequest& entry,
                                          Transport*& transport,
                                          std::string& preferred_proto) {
    auto target_segment_desc = metadata_->getSegmentDescByID(entry.target_id);
    if (!target_segment_desc) {
        return Status::InvalidArgument("Invalid target segment ID " +
                                       std::to_string(entry.target_id));
    }
    // Parse comma-separated protocols
    std::vector<std::string> protos;
    std::stringstream ss(target_segment_desc->protocol);
    std::string item;
    while (std::getline(ss, item, ',')) {
        if (!item.empty()) protos.push_back(item);
    }

    // hip GPU IPC and POSIX SHM cannot reach a remote host; downgrade an
    // explicit intra-node preference to a cross-host-capable transport
    // (mirrors the locality gate in selectTransport). Prefer rdma, then tcp.
    if ((preferred_proto == "hip" || preferred_proto == "musa" ||
         preferred_proto == "shm") &&
        !isLocalIpcReachableTarget(target_segment_desc->name,
                                   local_server_name_)) {
        std::string fallback;
        for (const char* candidate : {"rdma", "tcp"}) {
            if (std::find(protos.begin(), protos.end(), candidate) !=
                protos.end()) {
                fallback = candidate;
                break;
            }
        }
        if (fallback.empty()) {
            return Status::NotSupportedTransport(
                preferred_proto + " target is cross-host but segment " +
                std::to_string(entry.target_id) +
                " offers no cross-host transport (rdma/tcp)");
        }
        preferred_proto = fallback;
    }

#ifdef USE_ASCEND_HETEROGENEOUS
    // When USE_ASCEND_HETEROGENEOUS is enabled:
    // - Target side directly reuses RDMA Transport
    // - Initiator side uses heterogeneous_rdma_transport
    if (preferred_proto == "rdma" &&
        std::find(protos.begin(), protos.end(), "rdma") != protos.end()) {
        preferred_proto = "ascend";
    }
#endif
    if (!transport_map_.count(preferred_proto) && preferred_proto == "rdma" &&
        transport_map_.count("rdma_twosided")) {
        preferred_proto = "rdma_twosided";
    }
    if (!transport_map_.count(preferred_proto)) {
        return Status::NotSupportedTransport("Transport " + preferred_proto +
                                             " not installed");
    }
    // Segment metadata still advertises "rdma" for the twosided install.
    const std::string segment_proto =
        (preferred_proto == "rdma_twosided") ? "rdma" : preferred_proto;
    if (std::find(protos.begin(), protos.end(), segment_proto) ==
        protos.end()) {
        return Status::NotSupportedTransport(
            "Transport " + preferred_proto +
            " not supported by target segment");
    }
    transport = transport_map_[preferred_proto].get();
    return Status::OK();
}
#endif

Transport* MultiTransport::getTransport(const std::string& proto) {
    if (!transport_map_.count(proto)) return nullptr;
    return transport_map_[proto].get();
}

bool MultiTransport::isTcpOnly() const {
    // SHM is intra-node DRAM IPC, not a cross-host fabric. Ignore it so a
    // tcp+shm engine still auto-enables Store same-process memcpy.
    size_t n = transport_map_.size();
    if (transport_map_.count("shm")) --n;
    return n == 1 && transport_map_.count("tcp") == 1;
}

std::vector<Transport*> MultiTransport::listTransports() {
    std::vector<Transport*> transport_list;
    for (auto& entry : transport_map_)
        transport_list.push_back(entry.second.get());
    return transport_list;
}

void* MultiTransport::getBaseAddr() {
#ifdef USE_CXL
    Transport* transport = getTransport("cxl");
    if (transport) {
        auto* cxl_transport = dynamic_cast<CxlTransport*>(transport);
        return cxl_transport ? cxl_transport->getCxlBaseAddr() : 0;
    }
#endif
    return 0;
}

}  // namespace mooncake
