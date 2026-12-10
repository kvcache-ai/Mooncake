#include "batch_io_scheduler.h"

#include <new>
#include <optional>
#include <utility>

namespace mooncake {

struct BatchIoScheduler::PendingBatch::State {
    std::vector<IoWorkerPool::Job> jobs;
    std::vector<Complete> finalizers;
    std::optional<size_t> group_without_finalizer;
};

BatchIoScheduler::PendingBatch::PendingBatch() = default;
BatchIoScheduler::PendingBatch::~PendingBatch() = default;

tl::expected<std::unique_ptr<BatchIoScheduler>, ErrorCode>
BatchIoScheduler::Create(size_t workers, Ready ready,
                         std::chrono::milliseconds backoff,
                         std::string_view worker_name_prefix) {
    auto pool = IoWorkerPool::Create(workers, worker_name_prefix,
                                     std::move(ready), backoff);
    if (!pool) return tl::make_unexpected(pool.error());
    try {
        return std::make_unique<BatchIoScheduler>(PrivateTag{},
                                                  std::move(*pool));
    } catch (const std::bad_alloc&) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
}

BatchIoScheduler::BatchIoScheduler(PrivateTag,
                                   std::unique_ptr<IoWorkerPool> pool)
    : pool_(std::move(pool)) {}

BatchIoScheduler::~BatchIoScheduler() = default;

tl::expected<void, ErrorCode> BatchIoScheduler::PrepareTasks(
    PendingBatch& batch, size_t task_count, uint64_t affinity_key,
    const Execute& execute, const Complete& complete, Dispatch dispatch) {
    if (batch.error_ != ErrorCode::OK) return tl::make_unexpected(batch.error_);
    if (!execute) {
        batch.error_ = ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(batch.error_);
    }
    if (task_count == 0) return {};

    try {
        if (!batch.state_)
            batch.state_ = std::make_unique<PendingBatch::State>();
        auto& state = *batch.state_;
        size_t group;
        if (complete || !state.group_without_finalizer) {
            group = state.finalizers.size();
            state.finalizers.push_back(complete);
            if (!complete) state.group_without_finalizer = group;
        } else {
            group = *state.group_without_finalizer;
        }

        for (size_t index = 0; index < task_count; ++index) {
            state.jobs.push_back({affinity_key,
                                  [execute, index] { return execute(index); },
                                  group});
            if (dispatch == Dispatch::RoundRobin) ++affinity_key;
        }
        return {};
    } catch (const std::bad_alloc&) {
        batch.error_ = ErrorCode::NO_AVAILABLE_HANDLE;
    } catch (...) {
        batch.error_ = ErrorCode::INTERNAL_ERROR;
    }
    return tl::make_unexpected(batch.error_);
}

tl::expected<std::vector<BatchIoScheduler::TaskGroup>, ErrorCode>
BatchIoScheduler::Submit(PendingBatch& batch) {
    auto state = std::move(batch.state_);
    auto error = std::exchange(batch.error_, ErrorCode::OK);
    if (error != ErrorCode::OK) return tl::make_unexpected(error);
    if (!state) return std::vector<TaskGroup>{};
    return pool_->SubmitGroups(std::move(state->jobs),
                               std::move(state->finalizers));
}

tl::expected<void, ErrorCode> BatchIoScheduler::SubmitAndWait(
    PendingBatch& batch) {
    auto groups = Submit(batch);
    if (!groups) return tl::make_unexpected(groups.error());

    tl::expected<void, ErrorCode> result;
    for (const auto& group : *groups) {
        auto completed = group.Wait();
        if (result && !completed) result = completed;
    }
    return result;
}

void BatchIoScheduler::Shutdown() { pool_->Shutdown(); }

}  // namespace mooncake
