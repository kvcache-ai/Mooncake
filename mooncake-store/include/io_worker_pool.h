#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

// Resident workers with one FIFO per worker. Equal affinity keys in one pool
// always use the same worker. A group may contain jobs for multiple workers.
class IoWorkerPool {
    class Impl;
    struct PrivateTag {
        explicit PrivateTag() = default;
    };

   public:
    using Result = tl::expected<void, ErrorCode>;
    using Task = std::function<Result()>;
    using Complete = std::function<Result(Result)>;
    using Ready = std::function<bool()>;

    struct Job {
        uint64_t affinity_key;
        Task run;
        // Index into the finalizers passed to SubmitGroups.
        size_t group = 0;
    };

    class TaskGroup {
       public:
        // Waits for this group's jobs and finalizer. Call from outside the
        // pool's workers. Handles may outlive the pool.
        Result Wait() const;

       private:
        friend class IoWorkerPool;
        struct State;
        explicit TaskGroup(std::shared_ptr<State> state);
        std::shared_ptr<State> state_;
    };

    // The optional readiness gate applies to every job in this pool. A false
    // result defers execution for the backoff interval, preserving FIFO.
    static tl::expected<std::unique_ptr<IoWorkerPool>, ErrorCode> Create(
        size_t workers, std::string_view worker_name_prefix, Ready ready = {},
        std::chrono::milliseconds backoff = std::chrono::milliseconds(300));

    IoWorkerPool(PrivateTag, std::unique_ptr<Impl> impl) noexcept;
    ~IoWorkerPool();
    IoWorkerPool(const IoWorkerPool&) = delete;
    IoWorkerPool& operator=(const IoWorkerPool&) = delete;

    // Publishes jobs without waiting. The first job failure cancels queued
    // siblings. The optional finalizer runs once after all nonempty-group
    // jobs terminate, including on shutdown. It receives the first job error
    // and can report its own error. Callback exceptions become INTERNAL_ERROR.
    // Captured references must stay alive until Wait returns.
    tl::expected<TaskGroup, ErrorCode> SubmitGroup(std::vector<Job> jobs,
                                                   Complete complete = {});

    // Publishes all jobs together, or publishes none on error. Within each
    // worker queue jobs are inserted in input order. Each element of
    // finalizers defines a group, even when the callback is empty. Returned
    // handles follow the same order and have independent completion.
    tl::expected<std::vector<TaskGroup>, ErrorCode> SubmitGroups(
        std::vector<Job> jobs, std::vector<Complete> finalizers);

    Result RunAll(std::vector<Job> jobs);

    // Rejects new jobs, cancels queued jobs, and joins the workers after
    // running callbacks and finalizers finish. May race with submission.
    // Call from outside the pool's workers.
    void Shutdown();

   private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
