#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <future>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

namespace mooncake {

enum class LoopControl : uint8_t { Continue, Break };

/**
 * @brief Run each claimed index once and join all accepted jobs before return.
 * @param pool Borrowed pool. Enqueue must accept a job or throw before
 * acceptance.
 * @param count Number of indices in [0, count). An empty batch succeeds.
 * @param process Thread-safe callback. Break stops new claims once observed.
 *        In-flight callbacks finish. Never wait for nested work on this pool.
 * @return Null on success (including Break), otherwise the submission or worker
 *         exception. A nonempty batch requires at least one worker.
 */
template <typename Pool, typename F>
[[nodiscard]] std::exception_ptr ParallelFor(Pool& pool, size_t count,
                                             F&& process) {
    if (count == 0) {
        return nullptr;
    }
    const size_t workers = std::min(count, pool.size());
    if (workers == 0) {
        return std::make_exception_ptr(
            std::invalid_argument("ParallelFor requires a worker"));
    }
    std::atomic<size_t> next{0};
    std::atomic<bool> stop{false};
    auto worker = [&] {
        try {
            while (!stop.load()) {
                const size_t index = next.fetch_add(1);
                if (index >= count || stop.load()) {
                    break;
                }
                if (process(index) == LoopControl::Break) {
                    stop.store(true);
                }
            }
        } catch (...) {
            stop.store(true);
            throw;  // packaged_task captures the exception on this worker.
        }
    };

    std::vector<std::future<void>> jobs;
    std::exception_ptr error;
    try {
        // Recording an accepted job must not allocate or lose its future.
        jobs.reserve(workers);
        for (size_t i = 0; i < workers; ++i) {
            auto job = std::make_shared<std::packaged_task<void()>>(worker);
            auto future = job->get_future();
            pool.enqueue([job] { (*job)(); });
            jobs.push_back(std::move(future));
        }
    } catch (...) {
        stop.store(true);
        error = std::current_exception();
    }

    // The callback and claim state are borrowed until every accepted job exits.
    for (auto& job : jobs) {
        try {
            job.get();
        } catch (...) {
            if (!error) {
                error = std::current_exception();
            }
        }
    }
    return error;
}

}  // namespace mooncake
