#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

// Minimal multithreaded task pool for storage I/O: a fixed set of resident
// worker threads, each draining its own FIFO queue. RunAll executes a batch
// of caller jobs across the pool and blocks until every job has finished.
//
// Only scheduling: jobs own their result handling and referenced data, must
// keep it valid until RunAll returns, and must not throw. One queue per
// worker keeps the jobs of one work source (equal `affinity_key`) on one
// thread.
class IoWorkerPool {
   public:
    using Task = std::function<void()>;

    struct Job {
        // Stable identifier of the work source (e.g. a bucket id). Jobs with
        // equal keys always run on the same worker queue.
        uint64_t affinity_key = 0;
        Task run;
    };

    // Starts `workers` resident threads named `name_prefix` followed by
    // their zero-based index, truncated to platform limits. `workers` must
    // be nonzero. Returns INVALID_PARAMS for zero workers and
    // INTERNAL_ERROR if allocation or thread startup fails.
    static tl::expected<std::unique_ptr<IoWorkerPool>, ErrorCode> Create(
        size_t workers, std::string_view worker_name_prefix);

    // Discards queued jobs without running them and joins the workers. All
    // RunAll calls must have returned before destruction.
    ~IoWorkerPool();
    IoWorkerPool(const IoWorkerPool&) = delete;
    IoWorkerPool& operator=(const IoWorkerPool&) = delete;

    // Runs every job of the batch across the pool and blocks until all of
    // them have finished. Jobs may run concurrently and out of order. An
    // empty batch returns immediately. Jobs still queued when the pool is
    // shutting down are discarded without running.
    void RunAll(const std::vector<Job>& jobs);

    // Stops the pool: discards queued jobs without running them, lets
    // running jobs finish, and joins the workers. Safe to call repeatedly
    // and concurrently with RunAll; RunAll waiters are released because
    // discarded jobs still count as finished.
    void Shutdown();

   private:
    class Impl;
    explicit IoWorkerPool(std::unique_ptr<Impl> impl) noexcept;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
