#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <vector>

#include "io_worker_pool.h"

namespace mooncake {

// Prepares caller-defined I/O tasks and publishes them to a shared worker pool.
class BatchIoScheduler {
    struct PrivateTag {
        explicit PrivateTag() = default;
    };

   public:
    using TaskGroup = IoWorkerPool::TaskGroup;
    using Execute = std::function<IoWorkerPool::Result(size_t task_index)>;
    using Complete = IoWorkerPool::Complete;
    using Ready = IoWorkerPool::Ready;
    enum class Dispatch { SameWorker, RoundRobin };

    // The optional readiness gate defers queued I/O until it is ready.
    static tl::expected<std::unique_ptr<BatchIoScheduler>, ErrorCode> Create(
        size_t workers, Ready ready = {},
        std::chrono::milliseconds backoff = std::chrono::milliseconds(300),
        std::string_view worker_name_prefix = "mc-io-");

    BatchIoScheduler(PrivateTag, std::unique_ptr<IoWorkerPool> pool);
    ~BatchIoScheduler();
    BatchIoScheduler(const BatchIoScheduler&) = delete;
    BatchIoScheduler& operator=(const BatchIoScheduler&) = delete;

    class PendingBatch {
       public:
        PendingBatch();
        ~PendingBatch();
        PendingBatch(const PendingBatch&) = delete;
        PendingBatch& operator=(const PendingBatch&) = delete;

       private:
        friend class BatchIoScheduler;
        struct State;
        std::unique_ptr<State> state_;
        // A preparation failure invalidates the batch until it is consumed.
        ErrorCode error_ = ErrorCode::OK;
    };

    // Appends unpublished tasks, with indices local to this call. Equal keys
    // map to one worker. RoundRobin uses successive keys starting at
    // affinity_key so independent tasks can use different workers. Each
    // nonempty call with a finalizer defines its own
    // completion and cancellation group. Calls without a finalizer share a
    // single group in the batch. Zero tasks append nothing.
    tl::expected<void, ErrorCode> PrepareTasks(
        PendingBatch& batch, size_t task_count, uint64_t affinity_key,
        const Execute& execute, const Complete& complete = {},
        Dispatch dispatch = Dispatch::SameWorker);

    // Consumes and publishes the batch, or rejects the whole batch. Returns
    // handles in group preparation order without waiting. Captured references
    // must stay valid through the corresponding group's Wait.
    tl::expected<std::vector<TaskGroup>, ErrorCode> Submit(PendingBatch& batch);

    // Waits for every group. Returns the first failing group's error in
    // preparation order. Call from outside the pool's workers.
    tl::expected<void, ErrorCode> SubmitAndWait(PendingBatch& batch);

    // Stops the pool and joins the workers. May race with Submit and
    // SubmitAndWait. Call from outside the pool's workers.
    void Shutdown();

   private:
    std::unique_ptr<IoWorkerPool> pool_;
};

}  // namespace mooncake
